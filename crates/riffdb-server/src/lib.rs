#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    deny(
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::unwrap_used
    )
)]

//! Production composition and process providers for `riffdbd`.

/// Fixed stack reservation for dedicated production threads started after the
/// process-memory baseline. Tokio runtime workers use their separately owned
/// builder configuration.
pub(crate) const PRODUCTION_THREAD_STACK_BYTES: usize = 384 * 1024;

mod application_export_adapter;
mod application_reimport_adapter;
mod archive_worker;
mod auth_adapters;
mod clocks;
mod columnar_adapter;
mod columnar_worker;
mod config;
mod connection_auth;
mod consumer_adapter;
mod consumer_token;
mod control_plane_host;
mod cursor;
pub mod cutover_hold_gate;
mod daemon;
mod data_directory;
mod demotion_admission;
mod exact_provider_checkpoint_custody;
mod exact_provider_diagnostics;
mod exact_provider_generation;
mod exact_provider_graph;
mod exact_provider_owner;
mod exact_text_adapter;
#[cfg(feature = "test-fixtures")]
mod exact_text_probe;
mod follower_online_migration;
mod hibernation;
mod hosted_mcp;
mod http_ingress;
mod identifiers;
mod initial_native_dependency;
mod installation_adapter;
mod inventory_reload;
mod lifecycle;
mod lifecycle_service;
mod maintenance_adapter;
mod maintenance_driver;
mod maintenance_lifecycle;
mod maintenance_migration;
mod maintenance_recovery_controller;
mod notifications;
#[cfg(feature = "test-fixtures")]
mod online_cutover_probe;
mod online_migration_driver;
mod operational_logging;
mod operational_status;
mod outbox_adapter;
mod outbox_worker;
mod port_driver;
mod process_graph;
mod projection_adapter;
#[cfg(feature = "test-fixtures")]
mod projection_checkpoint_probe;
mod projection_read_source;
mod projection_worker;
mod promotion_admission;
mod promotion_receipt_finding;
mod read_adapters;
#[cfg(test)]
mod real_storage_support;
mod recovery_host;
pub mod replication_bootstrap;
pub mod replication_publication;
mod replication_registration_worker;
mod replication_role_state;
mod replication_source;
mod restore_retry_host;
mod retention_worker;
mod runtime_support;
mod saga_worker;
mod scrub_worker;
mod server_generation;
mod shutdown_census;
#[cfg(test)]
mod source_task_scaffold;
mod startup;
mod startup_census;
mod storage;
mod telemetry_exporter;
mod telemetry_http;
mod telemetry_ingress;
mod telemetry_metric_batches;
mod telemetry_metrics_worker;
mod telemetry_pipeline;
mod telemetry_worker;
mod version;

pub use daemon::riffdbd_main;

#[cfg(feature = "test-fixtures")]
pub mod test_fixtures {
    //! Closed process-level recovery fixtures unavailable to normal builds.

    /// Observes bounded promotion-recovery edges in the fixture daemon only.
    pub fn install_promotion_recovery_probe(probe: fn(&'static str)) -> bool {
        crate::daemon::promotion_retry::install_probe(probe)
    }

    pub use crate::archive_worker::install_archive_progress_probe;
    pub use crate::exact_text_probe::{ExactProviderTestPoint, install_exact_provider_probe};
    pub use crate::follower_online_migration::{
        FollowerBackfillTestPoint, install_follower_backfill_probe,
    };
    pub use crate::maintenance_recovery_controller::MaintenanceRecoveryTestPoint;
    pub use crate::online_cutover_probe::{OnlineCutoverTestPoint, install_online_cutover_probe};
    pub use crate::projection_checkpoint_probe::{
        ProjectionCheckpointRead, ProjectionProbeRetentionStep, ProjectionValidationEvent,
        install_projection_checkpoint_read_probe, install_projection_validation_probe,
    };

    /// Configures the fixture daemon's control plane from its environment
    /// (`ADR-0387`); `observe` receives its observation lines. Returns false
    /// when one is configured but malformed.
    pub fn install_control_plane_from_environment(observe: fn(&str)) -> bool {
        crate::control_plane_host::fixture::install_from_environment(observe)
    }

    use std::process::ExitCode;

    /// Runs the full daemon with exactly one explicitly injected abort point.
    ///
    /// The normal `riffdbd` entrypoint has no route to this function.
    #[must_use]
    pub fn riffdbd_main_with_maintenance_abort(point: MaintenanceRecoveryTestPoint) -> ExitCode {
        crate::daemon::riffdbd_test_fixture_main(point)
    }

    /// Observes the storage conversion host's phase edges in the fixture
    /// binary only (`PRT-008`).
    pub fn install_storage_conversion_probe(probe: fn(&'static str)) -> bool {
        crate::daemon::storage_conversion::install_probe(probe)
    }

    /// Runs `riffdbd` with the conversion host's test-fixtures registry. The
    /// normal `riffdbd` entrypoint registers no conversion.
    #[must_use]
    pub fn riffdbd_main_with_conversion_fixture() -> ExitCode {
        crate::daemon::riffdbd_conversion_fixture_main()
    }

    /// Runs `riffdbd` with the production conversion registry, so the
    /// installed probe observes the catalog conversion's edges (`CVT-007`).
    #[must_use]
    pub fn riffdbd_main_with_production_conversion() -> ExitCode {
        crate::daemon::riffdbd_production_conversion_fixture_main()
    }

    /// Lowers the scratch space the conversion host's dry run observes, so a
    /// test reaches the exact space refusal (`ADR-0384` decision 9).
    pub fn install_storage_conversion_scratch_limit(bytes: u64) -> bool {
        crate::daemon::storage_conversion::install_scratch_available_limit(bytes)
    }

    /// Leaves the conversion host's dry run no scratch space from now on, as a
    /// scratch filesystem that runs short mid-run (`ADR-0384` decision 9).
    pub fn exhaust_storage_conversion_scratch() {
        crate::daemon::storage_conversion::exhaust_scratch();
    }
}

/// Verified administrative source connection used by follower composition.
pub use daemon::replication_peer::VerifiedReplicationPeer;
