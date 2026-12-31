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
/// process-memory baseline: the storage crate's shared constant, 384 KiB in a
/// release build. Tokio runtime workers use their separately owned builder
/// configuration.
pub(crate) use riffdb_storage_redb::PRODUCTION_THREAD_STACK_BYTES;

#[expect(
    deprecated,
    reason = "RiffDB selects the ring TLS provider without aws-lc-rs"
)]
pub(crate) fn ring_crypto_provider() -> tokio_rustls::rustls::crypto::CryptoProvider {
    tokio_rustls::rustls::crypto::ring::default_provider()
}

mod activating_completion;
mod application_export_adapter;
mod application_reimport_adapter;
mod archive_worker;
mod auth_adapters;
mod clocks;
mod cluster_administration;
mod columnar_adapter;
#[cfg(feature = "test-fixtures")]
mod columnar_lifecycle_probe;
mod columnar_worker;
mod config;
mod connection_auth;
mod consumer_adapter;
mod consumer_token;
mod control_plane_host;
mod cursor;
pub mod cutover_hold_gate;
mod cutover_quorum;
mod cutover_report_lock;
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
mod installation_adapter;
mod inventory_reload;
mod key_reload;
mod lifecycle;
mod lifecycle_service;
mod maintenance_adapter;
pub mod maintenance_custody;
mod maintenance_driver;
mod maintenance_lifecycle;
mod maintenance_migration;
mod maintenance_recovery_controller;
#[cfg(feature = "test-fixtures")]
mod maintenance_status_probe;
mod member_registration_log;
mod member_streams;
mod notifications;
mod offline_cutover_hold;
#[cfg(feature = "test-fixtures")]
mod online_cutover_probe;
mod online_cutover_proposal;
mod online_migration_driver;
mod operational_logging;
mod operational_status;
mod outbox_adapter;
mod outbox_worker;
mod port_driver;
mod prepared_cutover_hold;
mod process_graph;
mod projection_adapter;
mod projection_read_source;
mod projection_worker;
mod promotion_admission;
mod promotion_receipt_finding;
mod proposal_audit;
#[cfg(feature = "test-fixtures")]
mod quiescence_fixture;
mod read_adapters;
#[cfg(test)]
mod real_storage_support;
mod recovery_host;
pub mod replication_bootstrap;
mod replication_follower_refusal;
pub mod replication_publication;
mod replication_registration_worker;
mod replication_role_state;
mod replication_source;
mod restore_retry_host;
mod retention_worker;
mod runtime_support;
mod saga_worker;
mod scrub_worker;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub mod seam_node_state;
#[cfg(not(feature = "test-fixtures"))]
mod seam_node_state;
mod seam_ports_prod;
#[cfg(feature = "test-fixtures")]
#[doc(hidden)]
pub mod seam_sim_bridge;
mod server_generation;
mod shared_pools;
mod shutdown_census;
#[cfg(test)]
mod source_task_scaffold;
mod source_worker;
mod startup;
mod startup_census;
mod storage;
mod storage_capacity_log;
mod storage_evidence;
mod telemetry_exporter;
mod telemetry_http;
mod telemetry_ingress;
mod telemetry_metric_batches;
mod telemetry_metrics_worker;
mod telemetry_pipeline;
mod telemetry_worker;
mod tls_reload;
mod version;
mod writer_hold;

pub use daemon::riffdbd_main;

#[cfg(feature = "test-fixtures")]
pub mod test_fixtures {
    //! Closed process-level recovery fixtures unavailable to normal builds.

    /// Observes bounded promotion-recovery edges in the fixture daemon only.
    pub fn install_promotion_recovery_probe(probe: fn(&'static str)) -> bool {
        crate::daemon::promotion_retry::install_probe(probe)
    }

    pub use crate::control_plane_host::coalescer::{AppendBatchCoalescer, AppendBatchStats};

    /// Submits one encoded `Append` payload through `coalescer` to `client`,
    /// falling back to unary `Append` if the coalescer bypasses the peer or
    /// oversized payload (`ADR-0444` Decision 3 boundary test helper).
    pub async fn submit_coalesced_append(
        coalescer: &std::sync::Arc<AppendBatchCoalescer>,
        endpoint: &str,
        tls_identity: &str,
        client: &riffdb_api_grpc::ControlPlaneWireClient,
        database: riffdb_types::DatabaseAlias,
        payload: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<Vec<u8>, riffdb_api_grpc::ControlPlaneWireError> {
        let key = (endpoint.to_owned(), tls_identity.to_owned(), Vec::new());
        match coalescer
            .submit_for_test(key, client.clone(), database.clone(), payload, timeout)
            .await
        {
            crate::control_plane_host::coalescer::CoalescedOutcome::Completed(res) => res,
            crate::control_plane_host::coalescer::CoalescedOutcome::FallbackUnary(bytes) => {
                client
                    .call(
                        riffdb_api_grpc::ControlRpcMethodV1::Append,
                        bytes,
                        database.as_str(),
                        timeout,
                    )
                    .await
            }
        }
    }

    pub use crate::archive_worker::install_archive_progress_probe;
    pub use crate::columnar_lifecycle_probe::{
        install_columnar_lifecycle_probe, install_projection_status_probe,
    };
    pub use crate::consumer_adapter::{
        install_contextual_lease_prepared_probe, install_hydrated_lease_expiry_probe,
        install_protected_lease_validation_probe,
    };
    pub use crate::exact_text_probe::install_exact_provider_policy_read_probe;
    pub use crate::exact_text_probe::{ExactProviderTestPoint, install_exact_provider_probe};

    /// Holds unrelated provider work in a process fixture without allocating its payload.
    pub fn reserve_exact_provider_fixture_work(
        bytes: u64,
    ) -> Result<
        riffdb_types::exact_provider_budget_v1::Reservation,
        riffdb_types::exact_provider_budget_v1::BudgetUnavailable,
    > {
        crate::exact_provider_graph::process_budget().reserve(bytes)
    }

    /// Returns active owned + reserved bytes in the separate compiled
    /// snapshot-ownership ledger (`ADR-0437` Decision 1) for fixture tests.
    pub fn exact_provider_snapshot_budget_used_bytes()
    -> Result<u64, riffdb_types::exact_provider_budget_v1::BudgetUnavailable> {
        let obs = crate::exact_provider_graph::process_snapshot_budget().observation()?;
        Ok(obs.owned_bytes.saturating_add(obs.reserved_bytes))
    }

    pub use crate::follower_online_migration::{
        FollowerBackfillTestPoint, install_follower_backfill_probe,
    };
    pub use crate::maintenance_recovery_controller::MaintenanceRecoveryTestPoint;
    pub use crate::maintenance_status_probe::{
        MaintenanceStatusTestPoint, install_maintenance_status_probe, set_terminal_release_wait,
    };
    pub use crate::notifications::install_commit_notification_read_probe;
    pub use crate::online_cutover_probe::{
        OnlineCutoverTestPoint, credit_cutover_park, install_online_cutover_probe,
    };

    /// Configures the fixture daemon's control plane from its environment
    /// (`ADR-0387`); `observe` receives its observation lines. Returns false
    /// when one is configured but malformed.
    pub fn install_control_plane_from_environment(observe: fn(&str)) -> bool {
        crate::control_plane_host::fixture::install_from_environment(observe)
    }

    /// The epoch this process's persisted vote maps to, as its vote cell
    /// publishes it; `None` without a control plane or before any vote.
    #[must_use]
    pub fn control_vote_epoch() -> Option<u64> {
        crate::control_plane_host::vote_cell()
            .and_then(|cell| cell.epoch())
            .map(|epoch| epoch.get())
    }

    /// Reports one stored online contract-migration receipt exactly as
    /// `GetContractMigrationOperation` reads it, with the lineage its
    /// migration bundle would supply (ADR-0388). `None` when the receipt
    /// cannot be reported.
    #[must_use]
    pub fn report_online_contract_migration_receipt(
        online: &riffdb_storage_api::OnlineContractMigrationReceiptV1,
        lineage: riffdb_types::ContractLineage,
    ) -> Option<riffdb_service::ContractMigrationOperationObservation> {
        crate::maintenance_adapter::report_online_receipt_fixture(online, lineage)
    }

    use std::process::ExitCode;

    /// Installs a deterministic millisecond wall clock for `ADR-0428` decision
    /// 7.2 differential noninterference daemon pairs (`test-fixtures` only).
    pub fn install_deterministic_clock_ms(initial_ms: i64) {
        crate::clocks::install_deterministic_clock_ms(initial_ms);
    }

    /// Sets the deterministic millisecond wall clock (`test-fixtures` only).
    #[must_use]
    pub fn set_deterministic_clock_ms(millis: i64) -> Option<i64> {
        crate::clocks::set_deterministic_clock_ms(millis)
    }

    /// Advances the deterministic millisecond wall clock (`test-fixtures` only).
    #[must_use]
    pub fn advance_deterministic_clock_ms(delta_ms: i64) -> Option<i64> {
        crate::clocks::advance_deterministic_clock_ms(delta_ms)
    }

    /// Installs a deterministic seeded UUIDv7 generator (`test-fixtures` only).
    pub fn install_deterministic_uuid_v7(seed: u64) {
        crate::identifiers::install_deterministic_uuid_v7(seed);
    }

    pub use crate::quiescence_fixture::wait_for_quiescence;

    /// Runs the full daemon with exactly one explicitly injected abort point.
    ///
    /// The normal `riffdbd` entrypoint has no route to this function.
    #[must_use]
    pub fn riffdbd_main_with_maintenance_abort(point: MaintenanceRecoveryTestPoint) -> ExitCode {
        crate::daemon::riffdbd_test_fixture_main(point)
    }
}

/// Verified administrative source connection used by follower composition.
pub use daemon::replication_peer::VerifiedReplicationPeer;
