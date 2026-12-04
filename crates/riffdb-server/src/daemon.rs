#![expect(
    clippy::expect_used,
    reason = "validated daemon startup retains its selected listener and refusal evidence"
)]

//! Hosted `riffdbd` process lifecycle for the runnable P1 checkpoint.

#[path = "daemon_demotion.rs"]
mod demotion;
#[path = "daemon_follower.rs"]
mod follower;
#[path = "daemon_promotion.rs"]
pub(crate) mod promotion;
#[path = "daemon_promotion_retry.rs"]
pub(crate) mod promotion_retry;

#[path = "daemon_replication_roles.rs"]
pub(crate) mod replication_roles;

mod checkpoint_progress;

#[path = "replication_peer.rs"]
pub(crate) mod replication_peer;

use crate::operational_logging::diagnostics::{Diagnostic, emit as emit_diagnostic};
use riffdb_storage_redb::SourceMaintenanceAccessV1;
use std::error::Error;
use std::fmt;
use std::fs;
use std::future::Future;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::num::NonZeroU32;
#[cfg(unix)]
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use futures_util::stream::FuturesUnordered;
use riffdb_api_grpc::{GrpcApplication, GrpcDatabaseRoutes, GrpcLifecycleRoute, GrpcRequestLimits};
use riffdb_api_mcp::MCP_PROTOCOL_VERSION;
use riffdb_auth::{NoopAuthenticationTelemetry, load_digest_key_providers};
use riffdb_config::{
    ApplicationListenerConfig, DirectTlsListenerConfig, ListenerBounds, LocalSocketListenerConfig,
    LoopbackCleartextListener, TlsServerIdentity,
};
use riffdb_contract_ir::EXECUTABLE_IR_VERSION_V1;
use riffdb_policy::{
    AuthorizationClock, AuthorizationClockError, NoopAuthorizationTelemetry, TrustedAudienceCatalog,
};
use riffdb_service::{
    BuildInfo, OfflineMaintenanceStartDisposition, RecoveryOfflineMaintenancePortError,
    RestoreOfflineBackupRequest, RiffDbService,
};
use riffdb_storage_api::{
    ContractMigrationReceiptV1, OfflineMaintenanceReceiptFailureV1,
    OfflineMaintenanceReceiptPhaseV1, OfflineMaintenanceReceiptV1,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    StartupValidationInputs, StorageError, StorageErrorKind, StorageValueError,
};
use riffdb_storage_redb::{
    RedbMaintenanceOperationEvidence, RedbMaintenanceReconciliation, RedbMaintenanceStorage,
};
use riffdb_types::{DatabaseAlias, OfflineMaintenanceOperationKind};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject as _};
use tokio::sync::futures::OwnedNotified;
use tokio::sync::oneshot;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinHandle as TokioJoinHandle};
use tokio::{io::AsyncRead, io::AsyncWrite, io::ReadBuf};
use tokio_rustls::TlsAcceptor;
use tokio_stream::Stream;
#[cfg(unix)]
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::{
    Server,
    server::{Connected, TcpIncoming},
};
use zeroize::Zeroizing;

use crate::clocks::{ProductionWallClocks, ServerProcessClockError};
use crate::config::{DatabaseConfig, ServerConfig, ServerConfigError};
use crate::hosted_mcp::{HostedMcp, HostedMcpStartError, HostedMcpStopError};
use crate::http_ingress::{HostedHttp, HostedHttpStartError, HostedHttpStopError};
use crate::identifiers::ProductionIdentifierSources;
use crate::lifecycle::ProductionLifecycleRoute;
use crate::maintenance_adapter::{
    MaintenanceController, MaintenanceTrigger, MigrationProcessExclusion,
    maintenance_trigger_channel, shared_maintenance_storage, start_result,
};
use crate::maintenance_driver::{
    MaintenanceDriverDependencies, MaintenanceDriverFailure, MaintenanceDriverRequest,
    MaintenanceDriverSuccess, OnlineRestorePreparation, PreparedOnlineRestore,
    RecoveryMaintenanceDriverRequest, complete_prepared_online_restore,
    contract_migration_backup_build_metadata, mark_draining, mark_offline,
    prepare_online_restore_stage, run_offline_maintenance, run_online_create_backup,
    run_online_storage_scrub, run_recovery_restore,
};
use crate::maintenance_lifecycle::MaintenanceLifecycle;
use crate::maintenance_migration::{MigrationDriverInputs, drive_contract_migration};
use crate::maintenance_recovery_controller::{
    MaintenanceRecoveryBoundary, MaintenanceRecoveryController,
};
use crate::process_graph::{
    ProductionDigestKeys, ProductionGraphBuildError, ProductionGraphBuilder,
    ProductionGraphShutdownError, RunningProductionGraph,
};
use crate::recovery_host::{
    RecoveryHostShutdownError, RecoveryHostStartError, RunningRecoveryHost,
};
use crate::restore_retry_host::{
    RestoreRetryHostShutdownError, RestoreRetryHostStartError, RunningRestoreRetryHost,
};
use crate::runtime_support::{RuntimeRoutingState, RuntimeStopReason};
use crate::startup::{RedbStartupError, open_redb_startup_with_extent_profile};

/// Bounded public-service scheduler width. Blocking storage ports retain their
/// separate eight-thread admission bound.
const RUNTIME_WORKER_THREADS: usize = 8;
const REQUEST_DURATION_LIMIT: Duration = Duration::from_secs(30);
const TRANSPORT_DRAIN_LIMIT: Duration = Duration::from_secs(35);
const RUNTIME_DRAIN_LIMIT: Duration = Duration::from_secs(5);
const SHUTDOWN_COMMAND: &[u8] = b"shutdown\n";
const READY_PROTOCOL: &str = "riffdbd-ready-v1";
const MAX_CERTIFICATE_CHAIN_BYTES: u64 = 256 * 1_024;
const MAX_PRIVATE_KEY_BYTES: u64 = 64 * 1_024;

type ShutdownReceiver = oneshot::Receiver<Result<ShutdownInput, ShutdownCommandError>>;

enum ReadyProcessTrigger {
    Command,
    ShutdownInputFailure,
    Signal(Result<(), io::Error>),
    Runtime(RuntimeStopReason),
    Transport(Result<Result<(), tonic::transport::Error>, JoinError>),
    McpTransport(Result<(), HostedMcpStopError>),
    HttpTransport(Result<(), HostedHttpStopError>),
    Maintenance(MaintenanceTrigger),
    OnlineRestoreCutover(Box<PreparedOnlineRestore>),
    DemoteToFollower(Box<crate::demotion_admission::DemotionTrigger>),
}

enum ReadyProcessCompletion {
    Stopped,
    Maintenance(MaintenanceTrigger),
    OnlineRestoreCutover(Box<PreparedOnlineRestore>),
    NextGeneration(Box<ReadyGeneration>),
}

enum RecoveryProcessTrigger {
    Signal(Result<(), io::Error>),
    Runtime,
    Transport(Result<Result<(), tonic::transport::Error>, JoinError>),
    Maintenance(Option<MaintenanceTrigger>),
}

enum RestoreRetryProcessTrigger {
    Signal(Result<(), io::Error>),
    Runtime,
    Transport(Result<Result<(), tonic::transport::Error>, JoinError>),
    Maintenance(Option<MaintenanceTrigger>),
}

enum RecoveryAttempt {
    Succeeded(Box<MaintenanceDriverSuccess>),
    Retry(RecoveryOfflineMaintenancePortError),
    /// An authorized format refusal with its durable terminal receipt; recovery
    /// stays open (`ADR-0404` Amendment 2 decision 1).
    Refused(riffdb_service::OfflineMaintenanceStartResult),
    Terminal(riffdb_service::OfflineMaintenanceStartResult),
    Stop(RecoveryOfflineMaintenancePortError),
}

struct ReadyGeneration {
    graph: RunningProductionGraph,
    routing: RuntimeRoutingState,
    cutover_route: Arc<crate::cutover_hold_gate::CutoverHoldRoute>,
    transport: HostedGrpc,
    hosted_mcp: Option<HostedMcp>,
    hosted_http: Option<HostedHttp>,
    demotion: Option<Arc<crate::demotion_admission::DemotionController>>,
    demotion_receiver:
        Option<tokio::sync::mpsc::Receiver<crate::demotion_admission::DemotionTrigger>>,
}

pub(crate) struct GenerationInputs {
    pub(crate) digest_keys: ProductionDigestKeys,
    pub(crate) startup_inputs: StartupValidationInputs,
    pub(crate) identifiers: ProductionIdentifierSources,
    pub(crate) clocks: ProductionWallClocks,
}

#[derive(Clone)]
struct ReconciledMaintenanceOperation {
    receipt: OfflineMaintenanceReceiptV1,
    evidence: RedbMaintenanceOperationEvidence,
}

#[path = "daemon_archive.rs"]
mod archive;
pub(crate) use archive::ResumableMaintenanceReceipt;

#[path = "daemon_online_migration.rs"]
mod online_migration;

pub(crate) enum InitialDatabaseAction {
    OpenCurrent,
    ResumeCurrent {
        receipt: ResumableMaintenanceReceipt,
        request: MaintenanceDriverRequest,
        validate_current_source: bool,
    },
    ResumeRecovery(riffdb_service::OfflineRestoreRequest),
    AwaitRestoreCredential(ResumableMaintenanceReceipt),
    AwaitRecoveryCredential(ResumableMaintenanceReceipt),
    RecoveryOnly,
    FailClosed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum IncompleteMaintenanceDecision {
    ResumeCreate,
    ResumePublishedCurrentRestore,
    ResumePublishedRecoveryRestore,
    AwaitCurrentCredential,
    AwaitRecoveryCredential,
    FailClosed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct IncompleteMaintenanceShape {
    kind: OfflineMaintenanceOperationKind,
    has_source_database: bool,
    phase: OfflineMaintenanceReceiptPhaseV1,
    named: bool,
    staged: bool,
    target: bool,
    has_staged_database_id: bool,
    has_manifest_identity: bool,
}

impl GenerationInputs {
    pub(crate) fn load(config: &ServerConfig) -> Result<Self, DaemonError> {
        let clocks = ProductionWallClocks::new();
        let digest_keys = load_production_digest_keys(config)?;
        let authorization_time = clocks
            .authorization()
            .now()
            .map_err(DaemonError::StartupClock)?;
        let startup_inputs = startup_validation_inputs(&digest_keys, authorization_time)?;
        Ok(Self {
            digest_keys,
            startup_inputs,
            identifiers: ProductionIdentifierSources::new(),
            clocks,
        })
    }
}

fn incomplete_maintenance_operation(
    reconciliation: &RedbMaintenanceReconciliation,
) -> Result<Option<ReconciledMaintenanceOperation>, DaemonError> {
    let mut incomplete = reconciliation
        .receipts()
        .receipts()
        .iter()
        .filter(|receipt| !receipt.current_phase().is_terminal());
    let Some(receipt) = incomplete.next() else {
        return Ok(None);
    };
    if incomplete.next().is_some() {
        return Err(DaemonError::MaintenanceDriver);
    }
    let evidence = reconciliation
        .operations()
        .iter()
        .copied()
        .find(|evidence| evidence.operation_id() == receipt.operation_id())
        .ok_or(DaemonError::MaintenanceDriver)?;
    Ok(Some(ReconciledMaintenanceOperation {
        receipt: receipt.clone(),
        evidence,
    }))
}

pub(crate) fn incomplete_contract_migration(
    reconciliation: &RedbMaintenanceReconciliation,
) -> Result<Option<ContractMigrationReceiptV1>, DaemonError> {
    let mut incomplete = reconciliation
        .migration_receipts()
        .iter()
        .filter(|receipt| !receipt.current_phase().is_terminal());
    let receipt = incomplete.next().cloned();
    if incomplete.next().is_some() {
        return Err(DaemonError::MaintenanceDriver);
    }
    Ok(receipt)
}

fn has_recovery_backup(reconciliation: &RedbMaintenanceReconciliation) -> bool {
    reconciliation
        .operations()
        .iter()
        .any(|evidence| evidence.named_backup_matches())
}

pub(crate) fn initial_database_action(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    reconciliation: &RedbMaintenanceReconciliation,
    target_requires_recovery: bool,
) -> Result<InitialDatabaseAction, DaemonError> {
    if let Some(action) = archive::scrub_initial_action(reconciliation)? {
        return Ok(action);
    }
    if let Some(action) =
        archive::initial_action(storage, reconciliation, target_requires_recovery)?
    {
        return Ok(action);
    }
    let mut retirements = reconciliation
        .retire_receipts()
        .receipts()
        .iter()
        .filter(|receipt| !receipt.current_phase().is_terminal());
    if let Some(retirement) = retirements.next() {
        if retirements.next().is_some()
            || incomplete_maintenance_operation(reconciliation)?.is_some()
        {
            return Err(DaemonError::MaintenanceDriver);
        }
        // Reconciliation bound the retirement to exactly one origin: its
        // create receipt, or else a succeeded contract migration.
        let origin = reconciliation
            .receipts()
            .receipts()
            .iter()
            .find(|receipt| {
                receipt.operation_id() == retirement.retirement().originating_create_operation_id()
            })
            .cloned()
            .map_or_else(
                || ResumableMaintenanceReceipt::Retirement(Box::new(retirement.clone())),
                ResumableMaintenanceReceipt::from,
            );
        return Ok(InitialDatabaseAction::ResumeCurrent {
            receipt: origin,
            request: MaintenanceDriverRequest::retire_backup(retirement.operation_id()),
            validate_current_source: true,
        });
    }
    let Some(operation) = incomplete_maintenance_operation(reconciliation)? else {
        return if target_requires_recovery && has_recovery_backup(reconciliation) {
            Ok(InitialDatabaseAction::RecoveryOnly)
        } else {
            Ok(InitialDatabaseAction::OpenCurrent)
        };
    };
    let receipt = operation.receipt;
    match decide_incomplete_maintenance(&receipt, operation.evidence) {
        IncompleteMaintenanceDecision::ResumeCreate => {
            let request = MaintenanceDriverRequest::create_backup(receipt.operation_id());
            Ok(InitialDatabaseAction::ResumeCurrent {
                receipt: receipt.into(),
                request,
                validate_current_source: true,
            })
        }
        IncompleteMaintenanceDecision::ResumePublishedCurrentRestore => {
            let request =
                MaintenanceDriverRequest::resume_published_restore(receipt.operation_id());
            Ok(InitialDatabaseAction::ResumeCurrent {
                receipt: receipt.into(),
                request,
                validate_current_source: false,
            })
        }
        IncompleteMaintenanceDecision::ResumePublishedRecoveryRestore => Ok(
            InitialDatabaseAction::ResumeRecovery(restore_request_from_receipt(&receipt)?.into()),
        ),
        IncompleteMaintenanceDecision::AwaitCurrentCredential => Ok(
            InitialDatabaseAction::AwaitRestoreCredential(receipt.into()),
        ),
        IncompleteMaintenanceDecision::AwaitRecoveryCredential => Ok(
            InitialDatabaseAction::AwaitRecoveryCredential(receipt.into()),
        ),
        IncompleteMaintenanceDecision::FailClosed => Ok(InitialDatabaseAction::FailClosed),
    }
}

fn decide_incomplete_maintenance(
    receipt: &OfflineMaintenanceReceiptV1,
    evidence: RedbMaintenanceOperationEvidence,
) -> IncompleteMaintenanceDecision {
    decide_incomplete_shape(IncompleteMaintenanceShape {
        kind: receipt.operation_kind(),
        has_source_database: receipt.source_database_id().is_some(),
        phase: receipt.current_phase(),
        named: evidence.named_backup_matches(),
        staged: evidence.staged_restore_matches(),
        target: evidence.configured_target_matches(),
        has_staged_database_id: receipt.staged_database_id().is_some(),
        has_manifest_identity: receipt.manifest_identity().is_some(),
    })
}

fn decide_incomplete_shape(shape: IncompleteMaintenanceShape) -> IncompleteMaintenanceDecision {
    let IncompleteMaintenanceShape {
        kind,
        has_source_database,
        phase,
        named,
        staged,
        target,
        has_staged_database_id,
        has_manifest_identity,
    } = shape;
    let has_complete_restore_identity = has_staged_database_id && has_manifest_identity;
    let has_consistent_restore_identity = has_staged_database_id == has_manifest_identity;
    match (kind, has_source_database, phase) {
        (
            OfflineMaintenanceOperationKind::CreateBackup,
            true,
            OfflineMaintenanceReceiptPhaseV1::Accepted | OfflineMaintenanceReceiptPhaseV1::Draining,
        ) if !named && !staged && !target && !has_staged_database_id && !has_manifest_identity => {
            IncompleteMaintenanceDecision::ResumeCreate
        }
        (
            OfflineMaintenanceOperationKind::CreateBackup,
            true,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ) if !staged && !target && !has_staged_database_id && (!has_manifest_identity || named) => {
            IncompleteMaintenanceDecision::ResumeCreate
        }
        (
            OfflineMaintenanceOperationKind::CreateBackup,
            true,
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
            | OfflineMaintenanceReceiptPhaseV1::Validating,
        ) if named && !staged && !target && !has_staged_database_id && has_manifest_identity => {
            IncompleteMaintenanceDecision::ResumeCreate
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            true,
            OfflineMaintenanceReceiptPhaseV1::Accepted | OfflineMaintenanceReceiptPhaseV1::Draining,
        ) if named && !staged && !target && !has_staged_database_id && !has_manifest_identity => {
            IncompleteMaintenanceDecision::AwaitCurrentCredential
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            true,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ) if named && staged && target && has_complete_restore_identity => {
            IncompleteMaintenanceDecision::ResumePublishedCurrentRestore
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            true,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ) if named && !target && has_consistent_restore_identity => {
            IncompleteMaintenanceDecision::AwaitCurrentCredential
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            true,
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
            | OfflineMaintenanceReceiptPhaseV1::Validating,
        ) if named && staged && target && has_complete_restore_identity => {
            IncompleteMaintenanceDecision::ResumePublishedCurrentRestore
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            false,
            OfflineMaintenanceReceiptPhaseV1::Accepted,
        ) if named && staged && !target && !has_staged_database_id && !has_manifest_identity => {
            IncompleteMaintenanceDecision::AwaitRecoveryCredential
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            false,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ) if named && staged && target && has_complete_restore_identity => {
            IncompleteMaintenanceDecision::ResumePublishedRecoveryRestore
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            false,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ) if named && staged && !target && has_consistent_restore_identity => {
            IncompleteMaintenanceDecision::AwaitRecoveryCredential
        }
        (
            OfflineMaintenanceOperationKind::RestoreBackup,
            false,
            OfflineMaintenanceReceiptPhaseV1::ArtifactPublished
            | OfflineMaintenanceReceiptPhaseV1::Validating,
        ) if named && staged && target && has_complete_restore_identity => {
            IncompleteMaintenanceDecision::ResumePublishedRecoveryRestore
        }
        _ => IncompleteMaintenanceDecision::FailClosed,
    }
}

fn restore_request_from_receipt(
    receipt: &OfflineMaintenanceReceiptV1,
) -> Result<RestoreOfflineBackupRequest, DaemonError> {
    let request = RestoreOfflineBackupRequest::new(
        receipt.operation_id(),
        receipt.backup_name().clone(),
        receipt.replacement_confirmation(),
    )
    .map_err(|_| DaemonError::MaintenanceDriver)?;
    if request.input_hash() != receipt.input_hash() {
        return Err(DaemonError::MaintenanceDriver);
    }
    Ok(request)
}

/// Runs the production `riffdbd` process and returns a conventional exit status.
///
/// Configuration failures are rendered through their bounded, value-redacted
/// diagnostics. All later process failures retain one static nonsecret message.
#[must_use]
pub fn riffdbd_main() -> ExitCode {
    if let Some(code) =
        crate::version::early_version_from_env().or_else(crate::version::early_help_from_env)
    {
        return code;
    }
    let mut logging = None;
    let result = run_from_process(MaintenanceRecoveryController::disabled(), &mut logging);
    if logging.is_some() {
        // Every store is closed: stop the drain tick and emit the samples
        // their last moments recorded (the backend read probe is recorded
        // when the engine drops).
        crate::storage_evidence::finish();
        crate::operational_logging::emit(crate::operational_logging::OperationalEvent::Lifecycle(
            if result.is_ok() {
                crate::operational_logging::Lifecycle::Stopped
            } else {
                crate::operational_logging::Lifecycle::Failed
            },
        ));
    }
    #[cfg(feature = "test-fixtures")]
    if std::env::var_os("RIFFDB_TEST_DAEMON_FAILURE_EVIDENCE").is_some_and(|value| value == "1")
        && let Err(error) = &result
    {
        // The recovery controller drains stderr without retaining its contents.
        // A fixture may request this closed kind on its bounded readiness pipe;
        // never forward the error's source, stored values, paths or identities.
        let _ = writeln!(std::io::stdout(), "{}", test_failure_evidence(error));
    }
    if logging.is_some() {
        if let Err(error) = &result {
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::Failure(error),
            );
        }
        return if result.is_ok() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        };
    }
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(DaemonError::Logging(error)) => {
            eprintln!("RDB-LOG-0000: {error}");
            ExitCode::FAILURE
        }
        Err(DaemonError::Config(error)) => {
            eprintln!("RDB-CONFIG-0001: {error}");
            ExitCode::FAILURE
        }
        Err(DaemonError::Startup(error @ RedbStartupError::Format(_))) => {
            // This source contains only manifest identities, bounded action
            // metadata, and static guidance. Paths and stored values remain
            // redacted by construction.
            eprintln!("RDB-FORMAT-0101: {error}");
            ExitCode::FAILURE
        }
        Err(error) => {
            // Stable, non-secret lifecycle kind only — never dump raw sources.
            // App-baseline and operators need the discriminant to diagnose mid-run
            // process death (e.g. transport_ended vs runtime_stopped).
            //
            // A startup refusal also names the closed storage class that caused
            // it. `kind=startup` alone is not diagnosable: a database that has
            // outgrown a startup validation bound and one that is genuinely
            // corrupt both print the same line and exit silently, which cost a
            // full instrumentation cycle to tell apart. `StorageErrorKind` is a
            // closed enum carrying no path, key, value, or identity, so naming
            // it leaks nothing the lifecycle kind does not already.
            if let DaemonError::Startup(ref startup) = error {
                match startup {
                    // A closed remedy (`ADR-0381` decision 11) names only the
                    // supported procedure, never a path, alias or stored value.
                    RedbStartupError::Storage(storage) => match storage.remedy() {
                        Some(remedy) => eprintln!(
                            "riffdbd startup validation refused the database class={:?} remedy={}: {}",
                            storage.kind(),
                            remedy.as_str(),
                            remedy.safe_message()
                        ),
                        None => eprintln!(
                            "riffdbd startup validation refused the database class={:?}",
                            storage.kind()
                        ),
                    },
                    RedbStartupError::Integrity(reason) => eprintln!(
                        "riffdbd startup validation refused the database integrity={reason:?}"
                    ),
                    RedbStartupError::Catalog(catalog) => {
                        eprintln!(
                            "riffdbd startup validation refused the database catalog={:?}",
                            catalog.kind()
                        );
                    }
                    RedbStartupError::Identifier(_) => {
                        eprintln!(
                            "riffdbd startup validation refused the database class=identifier"
                        );
                    }
                    RedbStartupError::Format(_) => {}
                }
            }
            if let DaemonError::GraphBuild(source) = &error {
                // The kind alone is true of fifteen different owners. The class
                // is a fixed string naming which one refused, with no path,
                // identity, or stored value in it.
                eprintln!(
                    "riffdbd process graph construction refused class={}",
                    source.class()
                );
            }
            if let DaemonError::MaintenanceStorage(source) = &error {
                eprintln!(
                    "riffdbd maintenance storage refused setting=backup_root class={:?}",
                    source.kind()
                );
            }
            if let DaemonError::MaintenanceStorageStartup {
                source,
                database_alias,
                origin,
            } = &error
            {
                match database_alias {
                    Some(alias) => eprintln!(
                        "riffdbd maintenance storage refused database_alias={} setting={} origin={} class={:?}",
                        alias.as_str(),
                        origin.setting(),
                        origin.as_str(),
                        source.kind()
                    ),
                    None => eprintln!(
                        "riffdbd maintenance storage refused setting={} origin={} class={:?}",
                        origin.setting(),
                        origin.as_str(),
                        source.kind()
                    ),
                }
            }
            eprintln!(
                "riffdbd terminated without reaching a clean process boundary kind={}",
                error.kind()
            );
            ExitCode::FAILURE
        }
    }
}

/// A configured control plane that refuses to start: a configuration that
/// disagrees with it is a typed configuration error; anything else stops
/// the maintenance driver.
fn control_plane_start_error(
    error: crate::control_plane_host::ControlPlaneStartError,
) -> DaemonError {
    match error {
        crate::control_plane_host::ControlPlaneStartError::Config(config) => {
            DaemonError::Config(config)
        }
        _ => DaemonError::MaintenanceDriver,
    }
}

#[cfg(feature = "test-fixtures")]
fn test_failure_evidence(error: &DaemonError) -> String {
    let mut evidence = format!("riffdbd-test-failure-v1\tkind={}", error.kind());
    match error {
        DaemonError::Startup(RedbStartupError::Storage(storage)) => {
            use std::fmt::Write as _;
            let _ = write!(evidence, " class={:?}", storage.kind());
            if let Some(remedy) = storage.remedy() {
                let _ = write!(evidence, " remedy={}", remedy.as_str());
            }
        }
        DaemonError::Startup(RedbStartupError::Integrity(reason)) => {
            use std::fmt::Write as _;
            let _ = write!(evidence, " integrity={reason:?}");
        }
        DaemonError::Startup(RedbStartupError::Catalog(catalog)) => {
            use std::fmt::Write as _;
            let _ = write!(evidence, " catalog={:?}", catalog.kind());
        }
        DaemonError::GraphBuild(source) => {
            use std::fmt::Write as _;
            let _ = write!(evidence, " class={}", source.class());
        }
        DaemonError::Replication(riffdb_service::ReplicationFailure::Source(source)) => {
            use std::fmt::Write as _;
            let _ = write!(evidence, " refusal={source:?}");
        }
        DaemonError::MaintenanceStorage(source)
        | DaemonError::MaintenanceStorageStartup { source, .. } => {
            use std::fmt::Write as _;
            let _ = write!(evidence, " class={:?}", source.kind());
        }
        DaemonError::Config(source) => {
            if let Some(reason) = source.ownership_reason() {
                use std::fmt::Write as _;
                let _ = write!(evidence, " reason={reason}");
            }
        }
        _ => {}
    }
    evidence
}

#[cfg(feature = "test-fixtures")]
pub(crate) fn riffdbd_test_fixture_main(
    point: crate::maintenance_recovery_controller::MaintenanceRecoveryTestPoint,
) -> ExitCode {
    let recovery = MaintenanceRecoveryController::armed(point.into());
    let mut logging = None;
    let result = run_from_process(recovery, &mut logging);
    crate::storage_evidence::finish();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(_error) => {
            eprintln!("riffdbd recovery fixture terminated before its armed boundary");
            ExitCode::FAILURE
        }
    }
}

fn run_from_process(
    recovery: MaintenanceRecoveryController,
    logging: &mut Option<crate::operational_logging::RunningLogging>,
) -> Result<(), DaemonError> {
    crate::startup_census::mark_process_start();
    let mut config = ServerConfig::from_process_args().map_err(DaemonError::Config)?;
    // The control plane's configuration and certificate material are refused
    // as configuration is, with their remedies, before anything is opened or
    // written (ADR-0393 decisions 1, 2 and 12).
    crate::control_plane_host::configure(&config).map_err(DaemonError::Config)?;
    // Before anything is written, logs included: own every data directory.
    // Under that lock the storage-format decision comes first (AFC-015): a
    // store another release wrote is refused before role-state binding reads
    // its engine and before demotion reconciliation writes the directory.
    // Only then read each role state once, refuse one written for another
    // store, and apply the rest.
    let current_directory = std::env::current_dir()
        .map_err(|_| DaemonError::Config(crate::config::ServerConfigError::InvalidPath))?;
    let claims = crate::data_directory::own_at_startup(&config, &current_directory)
        .map_err(DaemonError::Config)?;
    let format_refusal =
        match crate::data_directory::refuse_foreign_formats_at_startup(&config, &current_directory)
        {
            Ok(()) => {
                crate::data_directory::bind_at_startup(&mut config, &current_directory, claims)
                    .map_err(DaemonError::Config)?;
                // A control-plane node's source is its plane's designee,
                // bound from its stores or its join file (ADR-0414).
                crate::control_plane_host::bind_member_source(&mut config).map_err(|error| {
                    match error {
                        crate::control_plane_host::MemberSourceError::Config(error) => {
                            DaemonError::Config(error)
                        }
                        crate::control_plane_host::MemberSourceError::Store(error) => {
                            DaemonError::MaintenanceStorage(error)
                        }
                    }
                })?;
                None
            }
            Err(refusal) => Some(refusal),
        };
    // A format refusal is reported as every later one is: with logging
    // installed, so its RDB-LOG-0004 event carries the remedy (ADR-0401).
    *logging = Some(
        crate::operational_logging::RunningLogging::install(
            config.logging(),
            config.telemetry_signals(),
            config.telemetry_push(),
        )
        .map_err(DaemonError::Logging)?,
    );
    if let Some(refusal) = format_refusal {
        return Err(DaemonError::Startup(refusal));
    }
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.worker_threads(RUNTIME_WORKER_THREADS).enable_all();
    // Fixture builds only: `RIFFDB_TEST_MAX_BLOCKING_THREADS=<n>` lowers the
    // blocking pool's cap, so a test can show that no request holds a
    // blocking thread across a cutover swap (`ADR-0380` Amendment 3 item 3).
    #[cfg(feature = "test-fixtures")]
    if let Some(cap) = std::env::var("RIFFDB_TEST_MAX_BLOCKING_THREADS")
        .ok()
        .and_then(|cap| cap.parse::<usize>().ok())
        .filter(|cap| *cap > 0)
    {
        runtime.max_blocking_threads(cap);
    }
    let runtime = runtime.build().map_err(DaemonError::Runtime)?;
    let result = runtime.block_on(run_server(config, recovery));
    let deadline = std::time::Instant::now() + RUNTIME_DRAIN_LIMIT;
    if let Some(logging) = logging.as_mut() {
        logging.begin_final_drain(deadline);
    }
    runtime.shutdown_timeout(deadline.saturating_duration_since(std::time::Instant::now()));
    // Every storage clone that outlived the graph has now been dropped,
    // `redb::Database::drop` included. Reprint the release census with the
    // remainder filled in: this is the only receipt that can cover it.
    crate::shutdown_census::record_post_graph_release();
    emit_diagnostic(Diagnostic::Shutdown);
    emit_diagnostic(Diagnostic::Extents);
    emit_diagnostic(Diagnostic::JournalSpares(
        riffdb_storage_redb::writer_spare_census_v1(),
    ));
    emit_diagnostic(Diagnostic::Receipts);
    emit_diagnostic(Diagnostic::SourceValidation);
    emit_diagnostic(Diagnostic::SourceAdmission);
    emit_diagnostic(Diagnostic::SourceTurn);
    emit_diagnostic(Diagnostic::SourceReclamation);
    emit_diagnostic(Diagnostic::DurableFlushGroups);
    emit_diagnostic(Diagnostic::LocatorCache(
        riffdb_storage_redb::command_locator_cache_census_v1(),
    ));
    result
}

async fn run_server(
    mut config: ServerConfig,
    recovery: MaintenanceRecoveryController,
) -> Result<(), DaemonError> {
    // Register before any blocking startup work so a service-manager signal
    // cannot be lost while structural and catalog validation are running.
    let mut process_signal =
        ProductionShutdownSignal::register().map_err(DaemonError::ShutdownSignal)?;
    // Internal benchmark synchronization only: the runtime and signal owner
    // now exist, while no database or application population has been opened.
    emit_diagnostic(Diagnostic::ProcessBaseline);
    demotion::reconcile_pending_attachment_intents(&mut config).await?;
    crate::control_plane_host::check_startup(config.databases()).map_err(DaemonError::Config)?;
    // A control-plane member runs it in any role (ADR-0410 Amendment 9).
    if config.mode() == crate::config::ServerMode::Follower
        || crate::control_plane_host::hosted()
        || config.databases().len() > 1
        || config.uses_named_databases()
        || config
            .databases()
            .iter()
            .any(|db| db.limits().idle_hibernate().is_some())
    {
        return run_multi_database_server(config, &mut process_signal, &recovery).await;
    }
    let clocks = ProductionWallClocks::new();
    let started_at = clocks.process_time().map_err(DaemonError::ProcessClock)?;
    let digest_keys = load_production_digest_keys(&config)?;
    let authorization_time = clocks
        .authorization()
        .now()
        .map_err(DaemonError::StartupClock)?;
    let startup_inputs = startup_validation_inputs(&digest_keys, authorization_time)?;
    let identifiers = ProductionIdentifierSources::new();
    let database_ids = identifiers.database_ids();

    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let routing = RuntimeRoutingState::new();
    let maintenance_lifecycle = Arc::new(MaintenanceLifecycle::ready());
    let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        routing.clone(),
        Arc::clone(&maintenance_lifecycle),
    ));
    let cutover_route =
        crate::cutover_hold_gate::CutoverHoldRoute::new_initializing(lifecycle.clone());
    crate::control_plane_host::hold_cutover_route(&cutover_route);
    let lifecycle_for_grpc: Arc<dyn GrpcLifecycleRoute> = cutover_route.clone();
    let limits = GrpcRequestLimits::new(REQUEST_DURATION_LIMIT)
        .map_err(|_| DaemonError::GrpcConfiguration)?;
    let routes = Arc::new(
        GrpcDatabaseRoutes::new([(DatabaseAlias::default_alias(), lifecycle_for_grpc)])
            .map_err(|_| DaemonError::GrpcConfiguration)?,
    );
    crate::control_plane_host::serve_on(&routes);
    let application = GrpcApplication::with_database_routes_and_audience(
        routes,
        limits,
        config.audience().clone(),
    );
    let mut transport = HostedGrpc::bind(config.application_listener().clone(), &application)?;
    drop(application);
    let default_database_alias = config
        .databases()
        .first()
        .map_or_else(DatabaseAlias::default_alias, |db| db.alias().clone());
    let replication_roles::PreparedMaintenanceStartup {
        owner: mut maintenance_storage,
        reconciliation,
        promoted: mut promoted_startup,
    } = replication_roles::prepare(
        config.database_path(),
        &default_database_alias,
        config.backup_root(),
        None,
        startup_inputs.clone(),
        config.redb_commit_profile(),
        config.limits().extent_profile(),
    )
    .map_err(|err| err.with_database_backup_root(default_database_alias.clone()))?;
    let migration_startup = match incomplete_contract_migration(&reconciliation)? {
        None => None,
        Some(receipt) => {
            drop(promoted_startup.take());
            let build = contract_migration_backup_build_metadata()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let inputs = MigrationDriverInputs {
                startup: startup_inputs.clone(),
                database_ids: &database_ids,
                commit_profile: config.redb_commit_profile(),
                build: &build,
            };
            let (_, startup) = drive_contract_migration(&maintenance_storage, receipt, &inputs)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            Some(startup)
        }
    };
    let target_requires_recovery = if migration_startup.is_some() || promoted_startup.is_some() {
        false
    } else {
        maintenance_storage
            .configured_target_requires_recovery()
            .map_err(|source| {
                DaemonError::maintenance_startup(
                    source,
                    MaintenanceStartupOrigin::TargetRecoveryInspection,
                )
                .with_database_backup_root(default_database_alias)
            })?
    };
    let recovery_backup_available = has_recovery_backup(&reconciliation);
    let initial_action = initial_database_action(
        &mut maintenance_storage,
        &reconciliation,
        target_requires_recovery,
    )?;
    maintenance_lifecycle.set_online_execution_enabled(
        !recovery.is_armed() && !maintenance_storage.has_test_controller(),
    );
    let replication = config
        .databases()
        .first()
        .map(|database| database.replication().clone())
        .unwrap_or_default();
    crate::control_plane_host::open_store(&maintenance_storage, &replication, false)
        .map_err(control_plane_start_error)?;
    online_migration::resolve_activating_cutover_at_startup(
        &maintenance_storage,
        config.redb_commit_profile(),
    )?;
    let (maintenance_triggers, mut maintenance_receiver) = maintenance_trigger_channel();
    let maintenance = MaintenanceController::new(
        shared_maintenance_storage(maintenance_storage),
        Arc::clone(&maintenance_lifecycle),
        maintenance_triggers,
        config
            .databases()
            .first()
            .map(DatabaseConfig::archive_names)
            .unwrap_or_default(),
    );

    // ADR-0034 requires the real listener to exist before every blocking proof.
    let mut completed_initial_operation = None;
    let startup = if let Some(startup) = migration_startup {
        startup
    } else {
        if !matches!(
            initial_action,
            InitialDatabaseAction::OpenCurrent
                | InitialDatabaseAction::ResumeCurrent {
                    validate_current_source: true,
                    ..
                }
                | InitialDatabaseAction::AwaitRestoreCredential(_)
        ) {
            drop(promoted_startup.take());
        }
        match initial_action {
            InitialDatabaseAction::OpenCurrent => {
                match promoted_startup.take().map(Ok).unwrap_or_else(|| {
                    open_redb_startup_with_extent_profile(
                        config.database_path(),
                        startup_inputs.clone(),
                        &database_ids,
                        config.redb_commit_profile(),
                        config.limits().extent_profile(),
                    )
                }) {
                    Ok(startup) => startup,
                    Err(source)
                        if recovery_backup_available
                            && startup_failure_allows_recovery(&source) =>
                    {
                        maintenance_lifecycle
                            .enter_recovery_mode()
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                        return run_recovery_until_ready(
                            &config,
                            started_at,
                            transport,
                            lifecycle,
                            Arc::clone(&maintenance_lifecycle),
                            maintenance,
                            &mut maintenance_receiver,
                            &mut process_signal,
                            &identifiers,
                            &recovery,
                        )
                        .await;
                    }
                    Err(source) => {
                        lifecycle.stop();
                        transport.drain_after_signal().await?;
                        return Err(DaemonError::Startup(source));
                    }
                }
            }
            InitialDatabaseAction::ResumeCurrent {
                receipt,
                request,
                validate_current_source,
            } => {
                let operation_id = request.operation_id();
                let mut retained_target_history_incarnation = None;
                if validate_current_source {
                    let current = match promoted_startup.take().map(Ok).unwrap_or_else(|| {
                        open_redb_startup_with_extent_profile(
                            config.database_path(),
                            startup_inputs.clone(),
                            &database_ids,
                            config.redb_commit_profile(),
                            config.limits().extent_profile(),
                        )
                    }) {
                        Ok(current) => current,
                        Err(source)
                            if recovery_backup_available
                                && startup_failure_allows_recovery(&source) =>
                        {
                            maintenance_lifecycle
                                .enter_recovery_mode()
                                .map_err(|_| DaemonError::MaintenanceDriver)?;
                            return run_recovery_until_ready(
                                &config,
                                started_at,
                                transport,
                                lifecycle,
                                Arc::clone(&maintenance_lifecycle),
                                maintenance,
                                &mut maintenance_receiver,
                                &mut process_signal,
                                &identifiers,
                                &recovery,
                            )
                            .await;
                        }
                        Err(source) => {
                            lifecycle.stop();
                            transport.drain_after_signal().await?;
                            return Err(DaemonError::Startup(source));
                        }
                    };
                    if receipt.source_database_id() != Some(current.database_id()) {
                        drop(current);
                        lifecycle.stop();
                        transport.drain_after_signal().await?;
                        return Err(DaemonError::MaintenanceDriver);
                    }
                    retained_target_history_incarnation =
                        Some(current.retained_metadata().history_incarnation());
                    drop(current);
                }
                let dependencies = maintenance_driver_dependencies(
                    &config,
                    config.environment(),
                    &startup_inputs,
                    &digest_keys,
                    &identifiers,
                    &clocks,
                    &recovery,
                    retained_target_history_incarnation,
                    None,
                )?;
                let storage = maintenance.storage();
                let mut storage_slot = storage
                    .write()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                let mut storage = storage_slot
                    .ordinary_mut()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                mark_draining(&mut storage, &maintenance_lifecycle, operation_id)
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                mark_offline(&mut storage, &maintenance_lifecycle, operation_id)
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                let success = run_offline_maintenance(
                    &mut storage,
                    &maintenance_lifecycle,
                    &dependencies,
                    request,
                )
                .map_err(|_| DaemonError::MaintenanceDriver)?;
                completed_initial_operation = Some(operation_id);
                success.into_parts().1
            }
            InitialDatabaseAction::ResumeRecovery(request) => {
                let operation_id = request.operation_id();
                maintenance_lifecycle
                    .await_recovery_retry(operation_id, request.input_hash())
                    .and_then(|()| maintenance_lifecycle.begin_recovery_restore(operation_id))
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                let dependencies = maintenance_driver_dependencies(
                    &config,
                    config.environment(),
                    &startup_inputs,
                    &digest_keys,
                    &identifiers,
                    &clocks,
                    &recovery,
                    None,
                    None,
                )?;
                let storage = maintenance.storage();
                let mut storage_slot = storage
                    .write()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                let mut storage = storage_slot
                    .ordinary_mut()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                let success = run_recovery_restore(
                    &mut storage,
                    &maintenance_lifecycle,
                    &dependencies,
                    RecoveryMaintenanceDriverRequest::resume_published(request),
                )
                .map_err(|_| DaemonError::MaintenanceDriver)?;
                completed_initial_operation = Some(operation_id);
                success.into_parts().1
            }
            InitialDatabaseAction::AwaitRestoreCredential(receipt) => {
                let startup = promoted_startup
                    .take()
                    .map(Ok)
                    .unwrap_or_else(|| {
                        open_redb_startup_with_extent_profile(
                            config.database_path(),
                            startup_inputs.clone(),
                            &database_ids,
                            config.redb_commit_profile(),
                            config.limits().extent_profile(),
                        )
                    })
                    .map_err(DaemonError::Startup)?;
                if receipt.source_database_id() != Some(startup.database_id()) {
                    cutover_route.stop();
                    lifecycle.stop();
                    transport.drain_after_signal().await?;
                    return Err(DaemonError::MaintenanceDriver);
                }
                maintenance_lifecycle
                    .await_restore_retry(receipt.operation_id(), receipt.input_hash())
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                drop(activator);
                drop(cutover_route);
                return run_restore_retry_until_ready(
                    &config,
                    started_at,
                    startup,
                    receipt,
                    transport,
                    lifecycle,
                    Arc::clone(&maintenance_lifecycle),
                    maintenance,
                    &mut maintenance_receiver,
                    &mut process_signal,
                    &digest_keys,
                    &clocks,
                    &identifiers,
                    &recovery,
                )
                .await;
            }
            InitialDatabaseAction::AwaitRecoveryCredential(receipt) => {
                maintenance_lifecycle
                    .await_recovery_retry(receipt.operation_id(), receipt.input_hash())
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                drop(cutover_route);
                return run_recovery_until_ready(
                    &config,
                    started_at,
                    transport,
                    lifecycle,
                    Arc::clone(&maintenance_lifecycle),
                    maintenance,
                    &mut maintenance_receiver,
                    &mut process_signal,
                    &identifiers,
                    &recovery,
                )
                .await;
            }
            InitialDatabaseAction::RecoveryOnly => {
                maintenance_lifecycle
                    .enter_recovery_mode()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                drop(cutover_route);
                return run_recovery_until_ready(
                    &config,
                    started_at,
                    transport,
                    lifecycle,
                    Arc::clone(&maintenance_lifecycle),
                    maintenance,
                    &mut maintenance_receiver,
                    &mut process_signal,
                    &identifiers,
                    &recovery,
                )
                .await;
            }
            InitialDatabaseAction::FailClosed => {
                cutover_route.stop();
                lifecycle.stop();
                transport.drain_after_signal().await?;
                return Err(DaemonError::MaintenanceDriver);
            }
        }
    };
    let build = match build_info(&startup) {
        Ok(build) => build,
        Err(source) => {
            cutover_route.stop();
            lifecycle.stop();
            transport.drain_after_signal().await?;
            return Err(source);
        }
    };
    let (demotion, demotion_receiver) = crate::demotion_admission::DemotionController::channel();
    let graph = match ProductionGraphBuilder::new(
        startup,
        activator,
        digest_keys,
        &config,
        &config.databases()[0],
        started_at,
        build,
        identifiers,
        clocks,
        lifecycle.clone(),
        maintenance.clone(),
    )
    .with_demotion(Some(demotion.clone()))
    .build()
    {
        Ok(graph) => graph,
        Err(source) => {
            cutover_route.stop();
            lifecycle.stop();
            transport.drain_after_signal().await?;
            return Err(DaemonError::GraphBuild(source));
        }
    };
    cutover_route.install_active(graph.active_generation_routes());
    let mut hosted_mcp = if maintenance_lifecycle.credential_retry_restore_available() {
        None
    } else {
        match config.mcp_listener() {
            Some(mcp_listener) => {
                let Some(dependencies) = graph.hosted_mcp_dependencies() else {
                    cutover_route.stop();
                    let mut no_hosted_mcp = None;
                    let mut no_hosted_http = None;
                    shutdown_before_ready(
                        graph,
                        &mut transport,
                        &mut no_hosted_mcp,
                        &mut no_hosted_http,
                    )
                    .await?;
                    return Err(DaemonError::McpDependencies);
                };
                let dependencies = cutover_route.wrap_hosted_mcp_dependencies(dependencies);
                match HostedMcp::bind_listener(mcp_listener, config.mcp_origins(), dependencies)
                    .await
                {
                    Ok(hosted) => Some(hosted),
                    Err(source) => {
                        cutover_route.stop();
                        let mut no_hosted_mcp = None;
                        let mut no_hosted_http = None;
                        shutdown_before_ready(
                            graph,
                            &mut transport,
                            &mut no_hosted_mcp,
                            &mut no_hosted_http,
                        )
                        .await?;
                        return Err(DaemonError::McpStart(source));
                    }
                }
            }
            None => None,
        }
    };
    let mut hosted_http = if maintenance_lifecycle.credential_retry_restore_available() {
        None
    } else {
        match config.http_listener() {
            Some(http_listener) => {
                let dependencies =
                    cutover_route.wrap_hosted_http_dependencies(graph.hosted_http_dependencies());
                match HostedHttp::bind_listener(http_listener, dependencies).await {
                    Ok(hosted) => Some(hosted),
                    Err(source) => {
                        cutover_route.stop();
                        let mut no_hosted_http = None;
                        shutdown_before_ready(
                            graph,
                            &mut transport,
                            &mut hosted_mcp,
                            &mut no_hosted_http,
                        )
                        .await?;
                        return Err(DaemonError::HttpStart(source));
                    }
                }
            }
            None => None,
        }
    };

    if transport.is_finished()
        || hosted_mcp.as_ref().is_some_and(HostedMcp::is_finished)
        || hosted_http.as_ref().is_some_and(HostedHttp::is_finished)
    {
        let grpc_finished = transport.is_finished();
        let mcp_finished = hosted_mcp.as_ref().is_some_and(HostedMcp::is_finished);
        let http_finished = hosted_http.as_ref().is_some_and(HostedHttp::is_finished);
        if let Some(hosted_mcp) = hosted_mcp.as_mut() {
            hosted_mcp.begin_shutdown();
        }
        if let Some(hosted_http) = hosted_http.as_mut() {
            hosted_http.begin_shutdown();
        }
        let notification_stop_failed = graph.begin_transport_shutdown().is_err();
        let completion = if grpc_finished {
            transport.completed().await
        } else {
            transport.drain_after_signal().await
        };
        let mcp_completion = match hosted_mcp.as_mut() {
            Some(hosted_mcp) if mcp_finished => hosted_mcp.completed().await,
            Some(hosted_mcp) => hosted_mcp.drain_after_signal().await,
            None => Ok(()),
        };
        let http_completion = match hosted_http.as_mut() {
            Some(hosted_http) if http_finished => hosted_http.completed().await,
            Some(hosted_http) => hosted_http.drain_after_signal().await,
            None => Ok(()),
        };
        cutover_route.stop();
        let graph_result = graph.shutdown().await;
        if notification_stop_failed {
            return Err(DaemonError::NotificationShutdown);
        }
        graph_result.map_err(DaemonError::GraphShutdown)?;
        completion?;
        mcp_completion.map_err(DaemonError::McpStop)?;
        http_completion.map_err(DaemonError::HttpStop)?;
        return Err(if grpc_finished {
            DaemonError::TransportEnded
        } else if mcp_finished {
            DaemonError::McpTransportEnded
        } else {
            DaemonError::HttpTransportEnded
        });
    }
    // The transport and graph now own every route clone. Retaining this
    // composition temporary would retain the activated service and its redb
    // handles across the offline boundary.
    drop(lifecycle);

    if let Some(operation_id) = completed_initial_operation {
        maintenance_lifecycle
            .finish_ready(operation_id)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
    }
    let publish_initial = maintenance_lifecycle.ordinary_admission_available();
    run_ready_generations(
        &config,
        started_at,
        ReadyGeneration {
            graph,
            routing,
            cutover_route,
            transport,
            hosted_mcp,
            hosted_http,
            demotion: Some(demotion),
            demotion_receiver: Some(demotion_receiver),
        },
        publish_initial,
        maintenance_lifecycle,
        maintenance,
        &mut maintenance_receiver,
        &mut process_signal,
        &recovery,
    )
    .await
}

pub(crate) struct MultiDatabaseGraph {
    pub(crate) alias: DatabaseAlias,
    pub(crate) graph: Option<RunningProductionGraph>,
    follower: Option<follower::RunningFollowerGeneration>,
    pub(crate) lifecycle: Arc<ProductionLifecycleRoute>,
    pub(crate) routing: RuntimeRoutingState,
    pub(crate) maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    pub(crate) maintenance: Option<MaintenanceController>,
    pub(crate) maintenance_receiver: Option<tokio::sync::mpsc::Receiver<MaintenanceTrigger>>,
    pub(crate) generation: u64,
    pub(crate) _promotion: Option<Arc<crate::promotion_admission::PromotionController>>,
    pub(crate) promotion_receiver:
        Option<tokio::sync::mpsc::Receiver<crate::promotion_admission::PromotionTrigger>>,
    pub(crate) _demotion: Option<Arc<crate::demotion_admission::DemotionController>>,
    pub(crate) demotion_receiver:
        Option<tokio::sync::mpsc::Receiver<crate::demotion_admission::DemotionTrigger>>,
    pub(crate) hibernatable: Option<Arc<crate::hibernation::HibernatableDatabaseRoute>>,
    pub(crate) cutover_route: Option<Arc<crate::cutover_hold_gate::CutoverHoldRoute>>,
    pub(crate) idle_hibernate: Option<Duration>,
    pub(crate) deprovisioned: bool,
}

impl MultiDatabaseGraph {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_provisioned(
        alias: DatabaseAlias,
        graph: RunningProductionGraph,
        lifecycle: Arc<ProductionLifecycleRoute>,
        routing: RuntimeRoutingState,
        maintenance_lifecycle: Arc<MaintenanceLifecycle>,
        maintenance: MaintenanceController,
        maintenance_receiver: tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
        demotion: Arc<crate::demotion_admission::DemotionController>,
        demotion_receiver: tokio::sync::mpsc::Receiver<crate::demotion_admission::DemotionTrigger>,
        hibernatable: Option<Arc<crate::hibernation::HibernatableDatabaseRoute>>,
        idle_hibernate: Option<Duration>,
    ) -> Self {
        let cutover_route = hibernatable.is_none().then(|| {
            crate::cutover_hold_gate::CutoverHoldRoute::new(graph.active_generation_routes())
        });
        Self {
            alias,
            graph: Some(graph),
            follower: None,
            lifecycle,
            routing,
            maintenance_lifecycle,
            maintenance: Some(maintenance),
            maintenance_receiver: Some(maintenance_receiver),
            generation: 0,
            _promotion: None,
            promotion_receiver: None,
            _demotion: Some(demotion),
            demotion_receiver: Some(demotion_receiver),
            hibernatable,
            cutover_route,
            idle_hibernate,
            deprovisioned: false,
        }
    }

    pub(crate) fn grpc_route(&self) -> Arc<dyn GrpcLifecycleRoute> {
        if let Some(hibernatable) = self.hibernatable.as_ref() {
            hibernatable.clone()
        } else if let Some(cutover_route) = self.cutover_route.as_ref() {
            cutover_route.clone()
        } else {
            self.lifecycle.clone()
        }
    }

    pub(crate) fn hosted_mcp_dependencies(
        &self,
    ) -> Option<crate::process_graph::HostedMcpDependencies> {
        let dependencies = self
            .graph
            .as_ref()
            .and_then(RunningProductionGraph::hosted_mcp_dependencies)
            .or_else(|| {
                self.follower
                    .as_ref()
                    .and_then(follower::RunningFollowerGeneration::hosted_mcp_dependencies)
            })?;
        Some(if let Some(hibernatable) = self.hibernatable.as_ref() {
            hibernatable.wrap_hosted_mcp_dependencies(dependencies)
        } else if let Some(cutover_route) = self.cutover_route.as_ref() {
            cutover_route.wrap_hosted_mcp_dependencies(dependencies)
        } else {
            dependencies
        })
    }

    pub(crate) fn hosted_http_dependencies(
        &self,
    ) -> Option<crate::process_graph::HostedHttpDependencies> {
        let dependencies = self
            .graph
            .as_ref()
            .map(RunningProductionGraph::hosted_http_dependencies)
            .or_else(|| {
                self.follower
                    .as_ref()
                    .map(follower::RunningFollowerGeneration::hosted_http_dependencies)
            })?;
        Some(if let Some(hibernatable) = self.hibernatable.as_ref() {
            hibernatable.wrap_hosted_http_dependencies(dependencies)
        } else if let Some(cutover_route) = self.cutover_route.as_ref() {
            cutover_route.wrap_hosted_http_dependencies(dependencies)
        } else {
            dependencies
        })
    }

    pub(crate) async fn shutdown(self) -> Result<(), DaemonError> {
        let source = match self.graph {
            Some(graph) => graph.shutdown().await.map_err(DaemonError::GraphShutdown),
            None => Ok(()),
        };
        let follower = match self.follower {
            Some(follower) => follower.shutdown().await,
            None => Ok(()),
        };
        source.and(follower)
    }
}

struct MultiInitialRecovery {
    operation_id: riffdb_types::OfflineMaintenanceOperationId,
    startup: crate::startup::CheckedRedbStartup,
}

pub(crate) enum MultiDatabaseEvent {
    Promotion {
        database_index: usize,
        trigger: crate::promotion_admission::PromotionTrigger,
    },
    Demotion {
        database_index: usize,
        trigger: crate::demotion_admission::DemotionTrigger,
    },
    Maintenance {
        database_index: usize,
        trigger: MaintenanceTrigger,
    },
    OnlineMigrationCutover {
        database_index: usize,
        generation: u64,
        prepared: Box<crate::online_migration_driver::PreparedOnlineMigrationCutover>,
    },
    OnlineMaintenanceCompleted {
        database_index: usize,
        generation: u64,
        scrub_failed: bool,
        failed: bool,
    },
    RuntimeStopped {
        database_index: usize,
        generation: u64,
    },
    MaintenanceClosed {
        database_index: usize,
    },
    /// A deposed primary's decisive answer and source (ADR-0410 Amendment 9).
    Deposed(usize, Box<follower::DeposedRestart>),
    /// A follower restart over the store of generation `generation` that
    /// decided nothing yet, retried after its backoff (ADR-0410 Amendment 9
    /// decision 2).
    RetryFollowerRestart {
        database_index: usize,
        generation: u64,
        attempt: u32,
    },
}

enum MultiDatabaseStop {
    Clean,
    TransportEnded,
    McpEnded,
    HttpEnded,
}

async fn run_multi_database_server(
    mut config: ServerConfig,
    process_signal: &mut ProductionShutdownSignal,
    recovery: &MaintenanceRecoveryController,
) -> Result<(), DaemonError> {
    let process_clocks = ProductionWallClocks::new();
    let started_at = process_clocks
        .process_time()
        .map_err(DaemonError::ProcessClock)?;
    let digest_keys = load_production_digest_keys(&config)?;
    let authorization_time = process_clocks
        .authorization()
        .now()
        .map_err(DaemonError::StartupClock)?;
    let startup_inputs = startup_validation_inputs(&digest_keys, authorization_time)?;
    let migration_exclusion = Arc::new(MigrationProcessExclusion::new());

    struct PendingDatabase {
        alias: riffdb_types::DatabaseAlias,
        activator: riffdb_service::RiffDbServiceActivator,
        lifecycle: Arc<ProductionLifecycleRoute>,
        routing: RuntimeRoutingState,
        maintenance_lifecycle: Arc<MaintenanceLifecycle>,
        identifiers: ProductionIdentifierSources,
    }

    let mut pending = Vec::with_capacity(config.databases().len());
    let mut routes = Vec::with_capacity(config.databases().len());
    for database in config.databases() {
        let (public_initializing, _public_activator, public_issuer) =
            RiffDbService::begin_initialization();
        let public_route = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
            public_initializing,
            public_issuer,
            RuntimeRoutingState::new(),
            Arc::new(MaintenanceLifecycle::ready()),
        ));
        let route: Arc<dyn GrpcLifecycleRoute> = public_route;
        routes.push((database.alias().clone(), route));

        let (initializing, activator, issuer) = RiffDbService::begin_initialization();
        let routing = RuntimeRoutingState::new();
        let maintenance_lifecycle = Arc::new(MaintenanceLifecycle::ready());
        let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
            initializing,
            issuer,
            routing.clone(),
            Arc::clone(&maintenance_lifecycle),
        ));
        pending.push(PendingDatabase {
            alias: database.alias().clone(),
            activator,
            lifecycle,
            routing,
            maintenance_lifecycle,
            identifiers: ProductionIdentifierSources::new(),
        });
    }
    let routes =
        Arc::new(GrpcDatabaseRoutes::new(routes).map_err(|_| DaemonError::GrpcConfiguration)?);
    crate::control_plane_host::serve_on(&routes);
    let limits = GrpcRequestLimits::new(REQUEST_DURATION_LIMIT)
        .map_err(|_| DaemonError::GrpcConfiguration)?;
    let mut transport: Option<HostedGrpc> = None;
    let bind_transport = |transport: &mut Option<HostedGrpc>| -> Result<(), DaemonError> {
        if transport.is_none() {
            let application = GrpcApplication::with_database_routes_and_audience(
                Arc::clone(&routes),
                limits,
                config.audience().clone(),
            );
            *transport = Some(HostedGrpc::bind(
                config.application_listener().clone(),
                &application,
            )?);
        }
        Ok(())
    };

    let mut graphs = Vec::with_capacity(pending.len());
    let mut promotion_completions = Vec::with_capacity(pending.len());
    for (database, mut pending) in config.databases().iter().zip(pending) {
        let replication_roles::PreparedMaintenanceStartup {
            owner: mut maintenance_storage,
            reconciliation,
            promoted: mut promoted_startup,
        } = match replication_roles::prepare_role(
            database.database_path(),
            database.alias(),
            database.backup_root(),
            database.follower(),
            startup_inputs.clone(),
            config.redb_commit_profile(),
            database.limits().extent_profile(),
        ) {
            Ok(replication_roles::PreparedReplicationRole::Ready(value)) => *value,
            Ok(replication_roles::PreparedReplicationRole::Retry(value)) => {
                if let Err(source) = bind_transport(&mut transport) {
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(source);
                }
                match promotion_retry::await_retry(
                    &config,
                    database,
                    *value,
                    startup_inputs.clone(),
                    &digest_keys,
                    &process_clocks,
                    &routes,
                    transport.as_mut().expect("bound above"),
                    process_signal,
                )
                .await
                {
                    Ok(Some((prepared, completion))) => {
                        promotion_completions.push(completion);
                        prepared
                    }
                    Ok(None) => {
                        shutdown_multi_before_ready(&mut transport, graphs).await?;
                        return Ok(());
                    }
                    Err(source) => {
                        shutdown_multi_before_ready(&mut transport, graphs).await?;
                        return Err(source);
                    }
                }
            }
            Err(source) => {
                shutdown_multi_before_ready(&mut transport, graphs).await?;
                return Err(source.with_database_backup_root(database.alias().clone()));
            }
        };
        if database.follower().is_some() && promoted_startup.is_none() {
            // A follower never resumes source-only maintenance or starts a writer.
            // An unresolved promotion was already refused by local role recovery.
            let ordinary = incomplete_contract_migration(&reconciliation)?.is_none()
                && matches!(
                    initial_database_action(&mut maintenance_storage, &reconciliation, false)?,
                    InitialDatabaseAction::OpenCurrent
                );
            if !ordinary {
                shutdown_multi_before_ready(&mut transport, graphs).await?;
                return Err(DaemonError::MaintenanceDriver);
            }
            if let Err(error) = crate::control_plane_host::open_store(
                &maintenance_storage,
                database.replication(),
                true,
            ) {
                shutdown_multi_before_ready(&mut transport, graphs).await?;
                return Err(control_plane_start_error(error));
            }
            // A member takes part in its control plane before its follower
            // generation serves: while it resumes, crosses or rebuilds its
            // store from the designee it still votes and acknowledges appends
            // on its cluster listener, so a cluster that needs its vote keeps
            // a leader (ADR-0393 Amendment 1 decisions 1 and 6(c)).
            if crate::control_plane_host::hosted() {
                if let Err(source) = bind_transport(&mut transport) {
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(source);
                }
                crate::control_plane_host::start_held();
            }
            let (maintenance_triggers, maintenance_receiver) = maintenance_trigger_channel();
            let maintenance = MaintenanceController::new_with_migration_exclusion(
                shared_maintenance_storage(maintenance_storage),
                Arc::clone(&pending.maintenance_lifecycle),
                maintenance_triggers,
                Arc::clone(&migration_exclusion),
                database.archive_names(),
            );
            let (promotion, promotion_receiver) =
                crate::promotion_admission::PromotionController::channel();
            let follower = match follower::start(
                &config,
                database,
                startup_inputs.clone(),
                digest_keys.clone(),
                &process_clocks,
                pending.activator,
                pending.lifecycle.clone(),
                process_signal,
                promotion.clone(),
                maintenance.storage(),
            )
            .await
            {
                Ok(Some(follower)) => follower,
                Ok(None) => {
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Ok(());
                }
                Err(error) => {
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(error);
                }
            };
            graphs.push(MultiDatabaseGraph {
                alias: pending.alias,
                graph: None,
                follower: Some(follower),
                _promotion: Some(promotion),
                promotion_receiver: Some(promotion_receiver),
                _demotion: None,
                demotion_receiver: None,
                lifecycle: pending.lifecycle,
                routing: pending.routing,
                maintenance_lifecycle: pending.maintenance_lifecycle,
                maintenance: Some(maintenance),
                maintenance_receiver: Some(maintenance_receiver),
                generation: 0,
                hibernatable: None,
                cutover_route: None,
                idle_hibernate: None,
                deprovisioned: false,
            });
            continue;
        }
        let migration_startup = match incomplete_contract_migration(&reconciliation)? {
            None => None,
            Some(receipt) => {
                drop(promoted_startup.take());
                let build = contract_migration_backup_build_metadata()
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                let database_ids = pending.identifiers.database_ids();
                let inputs = MigrationDriverInputs {
                    startup: startup_inputs.clone(),
                    database_ids: &database_ids,
                    commit_profile: config.redb_commit_profile(),
                    build: &build,
                };
                match drive_contract_migration(&maintenance_storage, receipt, &inputs) {
                    Ok((_, startup)) => Some(startup),
                    Err(_) => {
                        shutdown_multi_before_ready(&mut transport, graphs).await?;
                        return Err(DaemonError::MaintenanceDriver);
                    }
                }
            }
        };
        let target_requires_recovery = if migration_startup.is_some() || promoted_startup.is_some()
        {
            false
        } else {
            maintenance_storage
                .configured_target_requires_recovery()
                .map_err(|source| {
                    DaemonError::maintenance_startup(
                        source,
                        MaintenanceStartupOrigin::TargetRecoveryInspection,
                    )
                    .with_database_backup_root(database.alias().clone())
                })?
        };
        let initial_action = initial_database_action(
            &mut maintenance_storage,
            &reconciliation,
            target_requires_recovery,
        )?;
        pending.maintenance_lifecycle.set_online_execution_enabled(
            !recovery.is_armed() && !maintenance_storage.has_test_controller(),
        );
        if let Err(error) = crate::control_plane_host::open_store(
            &maintenance_storage,
            database.replication(),
            false,
        ) {
            shutdown_multi_before_ready(&mut transport, graphs).await?;
            return Err(control_plane_start_error(error));
        }
        #[cfg(feature = "test-fixtures")]
        if std::env::var_os("RIFFDB_TEST_HOLD_PRIMARY_OPEN_UNTIL_DEPOSED").is_some()
            && crate::control_plane_host::hosted()
        {
            if let Err(source) = bind_transport(&mut transport) {
                shutdown_multi_before_ready(&mut transport, graphs).await?;
                return Err(source);
            }
            crate::control_plane_host::hold_primary_open_until_deposed().await;
        }
        if let Err(error) = online_migration::resolve_activating_cutover_at_startup(
            &maintenance_storage,
            config.redb_commit_profile(),
        ) {
            shutdown_multi_before_ready(&mut transport, graphs).await?;
            return Err(error);
        }
        let (maintenance_triggers, mut maintenance_receiver) = maintenance_trigger_channel();
        let maintenance = MaintenanceController::new_with_migration_exclusion(
            shared_maintenance_storage(maintenance_storage),
            Arc::clone(&pending.maintenance_lifecycle),
            maintenance_triggers,
            Arc::clone(&migration_exclusion),
            database.archive_names(),
        );
        let mut completed_initial_operation = None;
        let startup = if let Some(startup) = migration_startup {
            startup
        } else {
            if !matches!(
                initial_action,
                InitialDatabaseAction::OpenCurrent
                    | InitialDatabaseAction::ResumeCurrent {
                        validate_current_source: true,
                        ..
                    }
                    | InitialDatabaseAction::AwaitRestoreCredential(_)
            ) {
                drop(promoted_startup.take());
            }
            match initial_action {
                InitialDatabaseAction::OpenCurrent => {
                    match promoted_startup.take().map(Ok).unwrap_or_else(|| {
                        open_redb_startup_with_extent_profile(
                            database.database_path(),
                            startup_inputs.clone(),
                            &pending.identifiers.database_ids(),
                            config.redb_commit_profile(),
                            database.limits().extent_profile(),
                        )
                    }) {
                        Ok(startup) => startup,
                        Err(source) => {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Err(DaemonError::Startup(source));
                        }
                    }
                }
                InitialDatabaseAction::ResumeCurrent {
                    receipt,
                    request,
                    validate_current_source,
                } => {
                    let operation_id = request.operation_id();
                    let mut retained_target_history_incarnation = None;
                    if validate_current_source {
                        let current = promoted_startup
                            .take()
                            .map(Ok)
                            .unwrap_or_else(|| {
                                open_redb_startup_with_extent_profile(
                                    database.database_path(),
                                    startup_inputs.clone(),
                                    &pending.identifiers.database_ids(),
                                    config.redb_commit_profile(),
                                    database.limits().extent_profile(),
                                )
                            })
                            .map_err(DaemonError::Startup)?;
                        if receipt.source_database_id() != Some(current.database_id()) {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Err(DaemonError::MaintenanceDriver);
                        }
                        retained_target_history_incarnation =
                            Some(current.retained_metadata().history_incarnation());
                        drop(current);
                    }
                    let dependencies = maintenance_driver_dependencies(
                        &config,
                        database.environment(),
                        &startup_inputs,
                        &digest_keys,
                        &pending.identifiers,
                        &process_clocks,
                        recovery,
                        retained_target_history_incarnation,
                        None,
                    )?;
                    let storage = maintenance.storage();
                    let mut storage_slot = storage
                        .write()
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let mut storage = storage_slot
                        .ordinary_mut()
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    mark_draining(&mut storage, &pending.maintenance_lifecycle, operation_id)
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    mark_offline(&mut storage, &pending.maintenance_lifecycle, operation_id)
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let success = run_offline_maintenance(
                        &mut storage,
                        &pending.maintenance_lifecycle,
                        &dependencies,
                        request,
                    )
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                    completed_initial_operation = Some(operation_id);
                    success.into_parts().1
                }
                InitialDatabaseAction::ResumeRecovery(request) => {
                    let operation_id = request.operation_id();
                    pending
                        .maintenance_lifecycle
                        .await_recovery_retry(operation_id, request.input_hash())
                        .and_then(|()| {
                            pending
                                .maintenance_lifecycle
                                .begin_recovery_restore(operation_id)
                        })
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let dependencies = maintenance_driver_dependencies(
                        &config,
                        database.environment(),
                        &startup_inputs,
                        &digest_keys,
                        &pending.identifiers,
                        &process_clocks,
                        recovery,
                        None,
                        None,
                    )?;
                    let storage = maintenance.storage();
                    let mut storage_slot = storage
                        .write()
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let mut storage = storage_slot
                        .ordinary_mut()
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let success = run_recovery_restore(
                        &mut storage,
                        &pending.maintenance_lifecycle,
                        &dependencies,
                        RecoveryMaintenanceDriverRequest::resume_published(request),
                    )
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                    completed_initial_operation = Some(operation_id);
                    success.into_parts().1
                }
                InitialDatabaseAction::AwaitRestoreCredential(receipt) => {
                    let current = promoted_startup
                        .take()
                        .map(Ok)
                        .unwrap_or_else(|| {
                            open_redb_startup_with_extent_profile(
                                database.database_path(),
                                startup_inputs.clone(),
                                &pending.identifiers.database_ids(),
                                config.redb_commit_profile(),
                                database.limits().extent_profile(),
                            )
                        })
                        .map_err(DaemonError::Startup)?;
                    if receipt.source_database_id() != Some(current.database_id()) {
                        drop(current);
                        shutdown_multi_before_ready(&mut transport, graphs).await?;
                        return Err(DaemonError::MaintenanceDriver);
                    }
                    pending
                        .maintenance_lifecycle
                        .await_restore_retry(receipt.operation_id(), receipt.input_hash())
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let (offline_service, _offline_activator, offline_issuer) =
                        RiffDbService::begin_initialization();
                    let offline_lifecycle =
                        Arc::new(ProductionLifecycleRoute::new_with_maintenance(
                            offline_service,
                            offline_issuer,
                            RuntimeRoutingState::new(),
                            Arc::clone(&pending.maintenance_lifecycle),
                        ));
                    let retry_lifecycle =
                        std::mem::replace(&mut pending.lifecycle, offline_lifecycle);
                    let route: Arc<dyn GrpcLifecycleRoute> = retry_lifecycle.clone();
                    routes
                        .replace(&pending.alias, route)
                        .map_err(|_| DaemonError::GrpcConfiguration)?;
                    if let Err(source) = bind_transport(&mut transport) {
                        shutdown_multi_before_ready(&mut transport, graphs).await?;
                        return Err(source);
                    }
                    match await_multi_restore_retry(
                        &config,
                        database,
                        current,
                        receipt,
                        &digest_keys,
                        &process_clocks,
                        &pending.identifiers,
                        retry_lifecycle,
                        pending.maintenance_lifecycle.clone(),
                        maintenance.clone(),
                        &mut maintenance_receiver,
                        &routes,
                        process_signal,
                        transport.as_mut().expect("bound above"),
                        recovery,
                    )
                    .await
                    {
                        Ok(Some(recovered)) => {
                            completed_initial_operation = Some(recovered.operation_id);
                            let (initializing, activator, issuer) =
                                RiffDbService::begin_initialization();
                            let routing = RuntimeRoutingState::new();
                            pending.lifecycle =
                                Arc::new(ProductionLifecycleRoute::new_with_maintenance(
                                    initializing,
                                    issuer,
                                    routing.clone(),
                                    pending.maintenance_lifecycle.clone(),
                                ));
                            pending.activator = activator;
                            pending.routing = routing;
                            recovered.startup
                        }
                        Ok(None) => {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Ok(());
                        }
                        Err(source) => {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Err(source);
                        }
                    }
                }
                InitialDatabaseAction::AwaitRecoveryCredential(receipt) => {
                    pending
                        .maintenance_lifecycle
                        .await_recovery_retry(receipt.operation_id(), receipt.input_hash())
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let route: Arc<dyn GrpcLifecycleRoute> = pending.lifecycle.clone();
                    routes
                        .replace(&pending.alias, route)
                        .map_err(|_| DaemonError::GrpcConfiguration)?;
                    if let Err(source) = bind_transport(&mut transport) {
                        shutdown_multi_before_ready(&mut transport, graphs).await?;
                        return Err(source);
                    }
                    match await_multi_recovery(
                        &config,
                        database,
                        &pending.identifiers,
                        pending.lifecycle.clone(),
                        pending.maintenance_lifecycle.clone(),
                        maintenance.clone(),
                        &mut maintenance_receiver,
                        process_signal,
                        transport.as_mut().expect("bound above"),
                        recovery,
                    )
                    .await
                    {
                        Ok(Some(recovered)) => {
                            completed_initial_operation = Some(recovered.operation_id);
                            let (initializing, activator, issuer) =
                                RiffDbService::begin_initialization();
                            let routing = RuntimeRoutingState::new();
                            pending.lifecycle =
                                Arc::new(ProductionLifecycleRoute::new_with_maintenance(
                                    initializing,
                                    issuer,
                                    routing.clone(),
                                    pending.maintenance_lifecycle.clone(),
                                ));
                            pending.activator = activator;
                            pending.routing = routing;
                            recovered.startup
                        }
                        Ok(None) => {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Ok(());
                        }
                        Err(source) => {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Err(source);
                        }
                    }
                }
                InitialDatabaseAction::RecoveryOnly => {
                    pending
                        .maintenance_lifecycle
                        .enter_recovery_mode()
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let route: Arc<dyn GrpcLifecycleRoute> = pending.lifecycle.clone();
                    routes
                        .replace(&pending.alias, route)
                        .map_err(|_| DaemonError::GrpcConfiguration)?;
                    if let Err(source) = bind_transport(&mut transport) {
                        shutdown_multi_before_ready(&mut transport, graphs).await?;
                        return Err(source);
                    }
                    match await_multi_recovery(
                        &config,
                        database,
                        &pending.identifiers,
                        pending.lifecycle.clone(),
                        pending.maintenance_lifecycle.clone(),
                        maintenance.clone(),
                        &mut maintenance_receiver,
                        process_signal,
                        transport.as_mut().expect("bound above"),
                        recovery,
                    )
                    .await
                    {
                        Ok(Some(recovered)) => {
                            completed_initial_operation = Some(recovered.operation_id);
                            let (initializing, activator, issuer) =
                                RiffDbService::begin_initialization();
                            let routing = RuntimeRoutingState::new();
                            pending.lifecycle =
                                Arc::new(ProductionLifecycleRoute::new_with_maintenance(
                                    initializing,
                                    issuer,
                                    routing.clone(),
                                    pending.maintenance_lifecycle.clone(),
                                ));
                            pending.activator = activator;
                            pending.routing = routing;
                            recovered.startup
                        }
                        Ok(None) => {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Ok(());
                        }
                        Err(source) => {
                            shutdown_multi_before_ready(&mut transport, graphs).await?;
                            return Err(source);
                        }
                    }
                }
                InitialDatabaseAction::FailClosed => {
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(DaemonError::MaintenanceDriver);
                }
            }
        };
        let build = build_info(&startup)?;
        let (demotion, demotion_receiver) =
            crate::demotion_admission::DemotionController::channel();
        let graph = match ProductionGraphBuilder::new(
            startup,
            pending.activator,
            digest_keys.clone(),
            &config,
            database,
            started_at,
            build,
            pending.identifiers,
            ProductionWallClocks::new(),
            pending.lifecycle.clone(),
            maintenance.clone(),
        )
        .with_demotion(Some(demotion.clone()))
        .build()
        {
            Ok(graph) => graph,
            Err(source) => {
                shutdown_multi_before_ready(&mut transport, graphs).await?;
                return Err(DaemonError::GraphBuild(source));
            }
        };
        if let Some(operation_id) = completed_initial_operation {
            pending
                .maintenance_lifecycle
                .finish_ready(operation_id)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
        }
        let idle_hibernate = database.limits().idle_hibernate();
        let hibernatable = idle_hibernate.map(|_| {
            crate::hibernation::HibernatableDatabaseRoute::new(
                graph.active_generation_routes(),
                Arc::new(std::time::Instant::now),
                tokio::runtime::Handle::current(),
                crate::hibernation::make_production_wake_fn(
                    config.clone(),
                    database.clone(),
                    started_at,
                    Arc::clone(&pending.maintenance_lifecycle),
                    maintenance.clone(),
                    Some(demotion.clone()),
                ),
            )
        });
        let cutover_route = hibernatable.is_none().then(|| {
            crate::cutover_hold_gate::CutoverHoldRoute::new(graph.active_generation_routes())
        });
        graphs.push(MultiDatabaseGraph {
            alias: pending.alias,
            graph: Some(graph),
            follower: None,
            _promotion: None,
            promotion_receiver: None,
            _demotion: Some(demotion),
            demotion_receiver: Some(demotion_receiver),
            lifecycle: pending.lifecycle,
            routing: pending.routing,
            maintenance_lifecycle: pending.maintenance_lifecycle,
            maintenance: Some(maintenance),
            maintenance_receiver: Some(maintenance_receiver),
            generation: 0,
            hibernatable,
            cutover_route,
            idle_hibernate,
            deprovisioned: false,
        });
    }

    if graphs.iter().any(|graph| {
        !graph.routing.is_routing_allowed()
            || graph
                .follower
                .as_ref()
                .is_some_and(|follower| !follower.is_available())
    }) {
        shutdown_multi_before_ready(&mut transport, graphs).await?;
        return Err(DaemonError::RuntimeStopped);
    }
    for graph in &graphs {
        routes
            .replace(&graph.alias, graph.grpc_route())
            .map_err(|_| DaemonError::GrpcConfiguration)?;
    }

    let mut hosted_mcp = match config.mcp_listener() {
        Some(mcp_listener) => {
            let mut dependencies = Vec::with_capacity(graphs.len());
            for (database, graph) in config.databases().iter().zip(&graphs) {
                let Some(hosted) = graph.hosted_mcp_dependencies() else {
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(DaemonError::McpDependencies);
                };
                dependencies.push((database.alias().clone(), hosted));
            }
            match HostedMcp::bind_listener_routes(mcp_listener, config.mcp_origins(), dependencies)
                .await
            {
                Ok(hosted) => Some(hosted),
                Err(source) => {
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(DaemonError::McpStart(source));
                }
            }
        }
        None => None,
    };

    let mut hosted_http = match config.http_listener() {
        Some(http_listener) => {
            let mut dependencies = Vec::with_capacity(graphs.len());
            for (database, graph) in config.databases().iter().zip(&graphs) {
                let Some(hosted) = graph.hosted_http_dependencies() else {
                    if let Some(hosted) = hosted_mcp.as_mut() {
                        let _ = hosted.drain_after_signal().await;
                    }
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(DaemonError::HttpStart(HostedHttpStartError::Routes));
                };
                dependencies.push((database.alias().clone(), hosted));
            }
            match HostedHttp::bind_listener_routes(http_listener, dependencies).await {
                Ok(hosted) => Some(hosted),
                Err(source) => {
                    if let Some(hosted) = hosted_mcp.as_mut() {
                        let _ = hosted.drain_after_signal().await;
                    }
                    shutdown_multi_before_ready(&mut transport, graphs).await?;
                    return Err(DaemonError::HttpStart(source));
                }
            }
        }
        None => None,
    };

    let mut transport = match bind_transport(&mut transport) {
        Ok(_) => transport.take().expect("bound above"),
        Err(source) => {
            if let Some(hosted) = hosted_mcp.as_mut() {
                let _ = hosted.drain_after_signal().await;
            }
            if let Some(hosted) = hosted_http.as_mut() {
                let _ = hosted.drain_after_signal().await;
            }
            shutdown_multi_before_ready(&mut transport, graphs).await?;
            return Err(source);
        }
    };

    publish_readiness(transport.endpoint())?;
    for completion in promotion_completions {
        completion.complete();
    }
    let (shutdown_input, shutdown_thread) = spawn_shutdown_reader()?;
    let mut shutdown_input = Some(shutdown_input);
    let (event_sender, mut event_receiver) =
        tokio::sync::mpsc::channel(riffdb_types::MAX_DATABASES_PER_PROCESS.saturating_mul(2));
    let mut activating_completions = Vec::new();
    for (database_index, graph_entry) in graphs.iter().enumerate() {
        if graph_entry.maintenance_lifecycle.online_execution_enabled()
            && let (Some(graph), Some(maintenance)) =
                (graph_entry.graph.as_ref(), graph_entry.maintenance.as_ref())
        {
            let build = contract_migration_backup_build_metadata()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let shared_ports = graph.shared_read_ports();
            let reconciled = maintenance
                .reconcile_online_migration_after_reopen(&shared_ports, &build)
                .map_err(DaemonError::MaintenanceStorage)?;
            if let Some(receipt) = reconciled {
                match receipt.current_phase() {
                    riffdb_storage_api::OnlineMigrationPhaseV1::Snapshotting
                    | riffdb_storage_api::OnlineMigrationPhaseV1::Backfilling
                    | riffdb_storage_api::OnlineMigrationPhaseV1::CatchingUp => {
                        let _ = maintenance.claim_resumed_online_migration(
                            receipt.database_id(),
                            receipt.operation_id(),
                        );
                        let (tx, rx) = tokio::sync::oneshot::channel();
                        let _ = tx.send(());
                        let _ = event_sender
                            .send(MultiDatabaseEvent::Maintenance {
                                database_index,
                                trigger: MaintenanceTrigger::OnlineContractMigrationApply {
                                    operation_id: receipt.operation_id(),
                                    start_ready: rx,
                                },
                            })
                            .await;
                    }
                    riffdb_storage_api::OnlineMigrationPhaseV1::Paused => {
                        let _ = maintenance.claim_resumed_online_migration(
                            receipt.database_id(),
                            receipt.operation_id(),
                        );
                    }
                    riffdb_storage_api::OnlineMigrationPhaseV1::Activating => {
                        activating_completions.push(online_migration::spawn_activating_completion(
                            maintenance.clone(),
                            shared_ports,
                            build,
                        ));
                    }
                    riffdb_storage_api::OnlineMigrationPhaseV1::Proposed => {
                        activating_completions.push(online_migration::spawn_proposed_withdrawal(
                            maintenance.clone(),
                            shared_ports,
                            build,
                        ));
                    }
                    riffdb_storage_api::OnlineMigrationPhaseV1::CuttingOver
                    | riffdb_storage_api::OnlineMigrationPhaseV1::Complete
                    | riffdb_storage_api::OnlineMigrationPhaseV1::FailedClosed
                    | riffdb_storage_api::OnlineMigrationPhaseV1::Aborted => {}
                }
            }
        }
    }
    let mut monitors = Vec::with_capacity(graphs.len().saturating_mul(2));
    for (database_index, graph) in graphs.iter_mut().enumerate() {
        if let Some(mut receiver) = graph.promotion_receiver.take() {
            let sender = event_sender.clone();
            monitors.push(tokio::spawn(async move {
                while let Some(trigger) = receiver.recv().await {
                    if sender
                        .send(MultiDatabaseEvent::Promotion {
                            database_index,
                            trigger,
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }));
        }
        if let Some(mut receiver) = graph.demotion_receiver.take() {
            let sender = event_sender.clone();
            monitors.push(tokio::spawn(async move {
                while let Some(trigger) = receiver.recv().await {
                    if sender
                        .send(MultiDatabaseEvent::Demotion {
                            database_index,
                            trigger,
                        })
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }));
        }
        let mut receiver = graph
            .maintenance_receiver
            .take()
            .expect("each database owns one maintenance receiver");
        let sender = event_sender.clone();
        monitors.push(tokio::spawn(async move {
            while let Some(trigger) = receiver.recv().await {
                if sender
                    .send(MultiDatabaseEvent::Maintenance {
                        database_index,
                        trigger,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            let _ = sender
                .send(MultiDatabaseEvent::MaintenanceClosed { database_index })
                .await;
        }));
        monitors.push(spawn_multi_runtime_monitor(
            database_index,
            graph.generation,
            graph.routing.clone(),
            event_sender.clone(),
        ));
        let probe = follower::spawn_deposed_probe(database_index, &graph.alias, &event_sender);
        monitors.extend(probe);
    }

    let mut reloadable_inventory =
        crate::inventory_reload::ReloadableDatabaseInventory::load(&config);
    let mut has_hibernatable = graphs.iter().any(|graph| graph.idle_hibernate.is_some());
    let mut supervisor_tick = tokio::time::interval(Duration::from_millis(250));
    let stop = loop {
        let selected = tokio::select! {
            _ = supervisor_tick.tick(), if has_hibernatable || reloadable_inventory.is_some() => {
                if let Some(inventory) = reloadable_inventory.as_mut() {
                    inventory
                        .poll_and_reconcile(
                            &mut config,
                            started_at,
                            &migration_exclusion,
                            &routes,
                            &hosted_mcp,
                            &hosted_http,
                            &mut graphs,
                            &mut monitors,
                            &event_sender,
                            *recovery,
                        )
                        .await;
                    has_hibernatable = graphs
                        .iter()
                        .any(|graph| !graph.deprovisioned && graph.idle_hibernate.is_some());
                }
                if has_hibernatable {
                    for (index, graph) in graphs.iter_mut().enumerate() {
                        crate::hibernation::try_hibernate_if_idle(
                            index,
                            graph,
                            &mut monitors,
                            &event_sender,
                        )
                        .await?;
                    }
                }
                continue;
            }
            signal = process_signal.received() => {
                signal.map_err(DaemonError::ShutdownSignal)?;
                MultiDatabaseStop::Clean
            }
            input = wait_for_shutdown_input(&mut shutdown_input) => {
                match input {
                    Some(ReadyProcessTrigger::Command) => MultiDatabaseStop::Clean,
                    Some(ReadyProcessTrigger::ShutdownInputFailure) => {
                        return Err(DaemonError::ShutdownInput);
                    }
                    None => continue,
                    Some(_) => return Err(DaemonError::ShutdownInput),
                }
            }
            completion = transport.completed() => {
                completion?;
                MultiDatabaseStop::TransportEnded
            }
            completion = wait_for_hosted_mcp(&mut hosted_mcp) => {
                completion.map_err(DaemonError::McpStop)?;
                MultiDatabaseStop::McpEnded
            }
            completion = wait_for_hosted_http(&mut hosted_http) => {
                completion.map_err(DaemonError::HttpStop)?;
                MultiDatabaseStop::HttpEnded
            }
            event = event_receiver.recv() => {
                let Some(event) = event else {
                    return Err(DaemonError::RuntimeStopped);
                };
                match event {
                    MultiDatabaseEvent::RuntimeStopped {
                        database_index,
                        generation,
                    } => {
                        if let Some(graph) = graphs.get_mut(database_index) {
                            crate::hibernation::sync_awakened_generation(
                                database_index,
                                graph,
                                &mut monitors,
                                &event_sender,
                            );
                        }
                        if graphs
                            .get(database_index)
                            .is_some_and(|graph| graph.generation == generation)
                        {
                            let crossing =
                                follower::restarts_as_follower(&graphs[database_index]);
                            quarantine_multi_database_generation(
                                database_index,
                                &routes,
                                &hosted_mcp,
                                &hosted_http,
                                &mut graphs,
                            )
                            .await?;
                            // A control-plane follower whose designee moved to
                            // another incarnation restarts its generation,
                            // which crosses the `Fork` anchor in place before
                            // it reopens (ADR-0410 decision 2). A start that
                            // fails leaves the generation quarantined.
                            if crossing {
                                restart_follower_generation(
                                    &config,
                                    database_index,
                                    0,
                                    &mut graphs,
                                    &routes,
                                    &hosted_mcp,
                                    &hosted_http,
                                    &mut monitors,
                                    &event_sender,
                                )
                                .await;
                            }
                        }
                        continue;
                    }
                    MultiDatabaseEvent::RetryFollowerRestart {
                        database_index,
                        generation,
                        attempt,
                    } => {
                        // Only the same stopped generation is retried: a
                        // later event that restarted or replaced it wins.
                        if graphs.get(database_index).is_some_and(|graph| {
                            graph.generation == generation
                                && graph.graph.is_none()
                                && graph.follower.is_none()
                                && !graph.deprovisioned
                        }) {
                            restart_follower_generation(
                                &config,
                                database_index,
                                attempt,
                                &mut graphs,
                                &routes,
                                &hosted_mcp,
                                &hosted_http,
                                &mut monitors,
                                &event_sender,
                            )
                            .await;
                        }
                        continue;
                    }
                    MultiDatabaseEvent::Deposed(index, restart) => {
                        follower::close_deposed_primary(&mut config, graphs.get(index), *restart);
                        continue;
                    }
                    MultiDatabaseEvent::MaintenanceClosed { database_index } => {
                        quarantine_multi_database_generation(
                            database_index,
                            &routes,
                            &hosted_mcp,
                            &hosted_http,
                            &mut graphs,
                        )
                        .await?;
                        continue;
                    }
                    MultiDatabaseEvent::Promotion { database_index, trigger } => {
                        let replacement = promotion::run(&config, started_at, database_index, trigger,
                            &routes, &hosted_mcp, &hosted_http, &mut graphs, recovery).await;
                        match replacement {
                            Ok(true) => {
                                // The previous primary's unfinished migration
                                // was replicated here as a `Prepare` nothing
                                // will finish. A failure leaves it for the
                                // next startup, which reconciles it again.
                                if let (Some(graph), Some(maintenance)) = (
                                    graphs[database_index].graph.as_ref(),
                                    graphs[database_index].maintenance.as_ref(),
                                ) {
                                    let _ = maintenance.abort_unowned_online_migration_prepares(
                                        &graph.shared_read_ports(),
                                    );
                                }
                                let promoted_alias = graphs[database_index].alias.clone();
                                if let Some(db_mut) = config.databases_mut().iter_mut().find(|db| db.alias() == &promoted_alias) {
                                    db_mut.set_follower_override(None);
                                }
                                let any_follower = config.databases().iter().any(|db| db.follower().is_some());
                                config.set_mode_override(if any_follower {
                                    crate::config::ServerMode::Follower
                                } else {
                                    crate::config::ServerMode::Primary
                                });
                                if let Some(mut demote_rx) = graphs[database_index].demotion_receiver.take() {
                                    let sender = event_sender.clone();
                                    monitors.push(tokio::spawn(async move {
                                        while let Some(trigger) = demote_rx.recv().await {
                                            if sender
                                                .send(MultiDatabaseEvent::Demotion {
                                                    database_index,
                                                    trigger,
                                                })
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }));
                                }
                                monitors.push(spawn_multi_runtime_monitor(
                                    database_index, graphs[database_index].generation,
                                    graphs[database_index].routing.clone(), event_sender.clone(),
                                ));
                            },
                            Ok(false) => {
                                // A designation promotion that failed closed
                                // after taking the follower offline restarted
                                // it with a new promotion owner (ADR-0405
                                // decision 3). Its triggers and runtime are
                                // monitored as a demotion's follower is, or a
                                // later designation of this node would wait
                                // on an owner nothing serves.
                                if let Some(mut promo_rx) = graphs[database_index].promotion_receiver.take() {
                                    let sender = event_sender.clone();
                                    monitors.push(tokio::spawn(async move {
                                        while let Some(trigger) = promo_rx.recv().await {
                                            if sender
                                                .send(MultiDatabaseEvent::Promotion {
                                                    database_index,
                                                    trigger,
                                                })
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }));
                                    monitors.push(spawn_multi_runtime_monitor(
                                        database_index, graphs[database_index].generation,
                                        graphs[database_index].routing.clone(), event_sender.clone(),
                                    ));
                                }
                            },
                            Err(_) => quarantine_multi_database_generation(database_index, &routes, &hosted_mcp, &hosted_http, &mut graphs).await?,
                        }
                        continue;
                    }
                    MultiDatabaseEvent::Demotion { database_index, trigger } => {
                        let demoted = demotion::run_multi(
                            &mut config,
                            database_index,
                            trigger,
                            &routes,
                            &hosted_mcp,
                            &hosted_http,
                            &mut graphs,
                        )
                        .await;
                        match demoted {
                            Ok(true) => {
                                if let Some(mut promo_rx) = graphs[database_index].promotion_receiver.take() {
                                    let sender = event_sender.clone();
                                    monitors.push(tokio::spawn(async move {
                                        while let Some(trigger) = promo_rx.recv().await {
                                            if sender
                                                .send(MultiDatabaseEvent::Promotion {
                                                    database_index,
                                                    trigger,
                                                })
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                    }));
                                }
                                monitors.push(spawn_multi_runtime_monitor(
                                    database_index,
                                    graphs[database_index].generation,
                                    graphs[database_index].routing.clone(),
                                    event_sender.clone(),
                                ));
                            }
                            Ok(false) => {}
                            Err(_) => {
                                quarantine_multi_database_generation(
                                    database_index,
                                    &routes,
                                    &hosted_mcp,
                                    &hosted_http,
                                    &mut graphs,
                                )
                                .await?;
                            }
                        }
                        continue;
                    }
                    MultiDatabaseEvent::OnlineMigrationCutover {
                        database_index,
                        generation: expected_generation,
                        prepared,
                    } => {
                        if graphs
                            .get(database_index)
                            .is_none_or(|g| g.deprovisioned || g.generation != expected_generation)
                        {
                            continue;
                        }
                        let cutover = {
                            let generation_ref = &mut graphs[database_index];
                            let Some(database) = config
                                .databases()
                                .iter()
                                .find(|db| db.alias() == &generation_ref.alias)
                            else {
                                continue;
                            };
                            online_migration::execute_multi_db_online_cutover(
                                &config,
                                database,
                                started_at,
                                generation_ref,
                                &routes,
                                &hosted_mcp,
                                &hosted_http,
                                recovery,
                                *prepared,
                            )
                            .await
                        };
                        if let Ok(deferred) = cutover {
                            monitors.push(spawn_multi_runtime_monitor(
                                database_index,
                                graphs[database_index].generation,
                                graphs[database_index].routing.clone(),
                                event_sender.clone(),
                            ));
                            if let Some((op_id, next_attempts, retry_delay)) = deferred
                                && let Ok(task) =
                                    online_migration::spawn_multi_db_online_migration_with_attempts(
                                        &config,
                                        database_index,
                                        &mut graphs[database_index],
                                        event_sender.clone(),
                                        op_id,
                                        next_attempts,
                                        retry_delay,
                                    )
                            {
                                monitors.push(task);
                            }
                        } else {
                            quarantine_multi_database_generation(
                                database_index,
                                &routes,
                                &hosted_mcp,
                                &hosted_http,
                                &mut graphs,
                            )
                            .await?;
                        }
                        continue;
                    }
                    MultiDatabaseEvent::OnlineMaintenanceCompleted {
                        database_index,
                        generation: event_generation,
                        scrub_failed,
                        failed,
                    } => {
                        if let Some(entry) = graphs.get(database_index)
                            && !entry.deprovisioned
                            && entry.generation == event_generation
                        {
                            if failed {
                                quarantine_multi_database_generation(
                                    database_index,
                                    &routes,
                                    &hosted_mcp,
                                    &hosted_http,
                                    &mut graphs,
                                )
                                .await?;
                            } else if scrub_failed && let Some(graph) = entry.graph.as_ref() {
                                graph.record_online_scrub_failure();
                            }
                        }
                        continue;
                    }
                    MultiDatabaseEvent::Maintenance {
                        database_index,
                        mut trigger,
                    } => {
                        if graphs.get(database_index).is_some_and(|g| {
                            !g.deprovisioned
                                && g.maintenance_lifecycle.online_execution_enabled()
                                && matches!(
                                    &trigger,
                                    MaintenanceTrigger::CreateBackup { .. }
                                        | MaintenanceTrigger::StorageScrub { .. }
                                )
                        }) {
                            // F-144: Spawn multi-DB online backup/scrub asynchronously
                            // instead of awaiting inline in the supervisor `select!` loop
                            // so other databases' promotions/demotions/health stay responsive.
                            let entry = &graphs[database_index];
                            let event_generation = entry.generation;
                            let shared_ports = entry.graph.as_ref().map(|g| g.shared_read_ports());
                            let storage = entry.maintenance.as_ref().map(|m| m.storage());
                            let maintenance_lifecycle = Arc::clone(&entry.maintenance_lifecycle);
                            let config_clone = config.clone();
                            let sender = event_sender.clone();
                            monitors.push(tokio::spawn(async move {
                                let (failed, scrub_failed) = if trigger
                                    .wait_for_start_ready()
                                    .await
                                    .is_err()
                                {
                                    (true, false)
                                } else {
                                    let (Some(shared_ports), Some(storage)) =
                                        (shared_ports, storage)
                                    else {
                                        let _ = sender
                                            .send(MultiDatabaseEvent::OnlineMaintenanceCompleted {
                                                database_index,
                                                generation: event_generation,
                                                scrub_failed: false,
                                                failed: true,
                                            })
                                            .await;
                                        return;
                                    };
                                    match trigger {
                                        MaintenanceTrigger::CreateBackup { request, .. } => {
                                            let op_id = request.operation_id();
                                            let res = tokio::task::spawn_blocking(move || {
                                                let mut slot = storage
                                                    .write_for_online_task(op_id)
                                                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                                                let mut maint = slot
                                                    .ordinary_mut()
                                                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                                                run_online_create_backup(
                                                    &mut maint,
                                                    &shared_ports,
                                                    &maintenance_lifecycle,
                                                    op_id,
                                                )
                                                .map_err(|_| DaemonError::MaintenanceDriver)
                                            })
                                            .await;
                                            (!matches!(res, Ok(Ok(()))), false)
                                        }
                                        MaintenanceTrigger::StorageScrub { request, .. } => {
                                            let op_id = request.operation_id();
                                            let res = tokio::task::spawn_blocking(move || {
                                                let prepared =
                                                    GenerationInputs::load(&config_clone)?;
                                                let mut slot = storage
                                                    .write_for_online_task(op_id)
                                                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                                                let mut maint = slot
                                                    .ordinary_mut()
                                                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                                                run_online_storage_scrub(
                                                    &mut maint,
                                                    &shared_ports,
                                                    &maintenance_lifecycle,
                                                    prepared.startup_inputs,
                                                    op_id,
                                                )
                                                .map_err(|_| DaemonError::MaintenanceDriver)
                                            })
                                            .await;
                                            match res {
                                                Ok(Ok(clean)) => (false, !clean),
                                                _ => (true, false),
                                            }
                                        }
                                        _ => (true, false),
                                    }
                                };
                                let _ = sender
                                    .send(MultiDatabaseEvent::OnlineMaintenanceCompleted {
                                        database_index,
                                        generation: event_generation,
                                        scrub_failed,
                                        failed,
                                    })
                                    .await;
                            }));
                            continue;
                        }
                        if graphs.get(database_index).is_some_and(|g| {
                            !g.deprovisioned
                                && g.maintenance_lifecycle.online_execution_enabled()
                                && matches!(
                                    &trigger,
                                    MaintenanceTrigger::OnlineContractMigrationApply { .. }
                                )
                        }) {
                            let spawned = async {
                                trigger
                                    .wait_for_start_ready()
                                    .await
                                    .map_err(|()| DaemonError::MaintenanceDriver)?;
                                let MaintenanceTrigger::OnlineContractMigrationApply {
                                    operation_id,
                                    ..
                                } = trigger
                                else {
                                    return Err(DaemonError::MaintenanceDriver);
                                };
                                online_migration::spawn_multi_db_online_migration(
                                    &config,
                                    database_index,
                                    &mut graphs[database_index],
                                    event_sender.clone(),
                                    operation_id,
                                )
                            }
                            .await;
                            match spawned {
                                Ok(monitor) => monitors.push(monitor),
                                Err(_) => {
                                    quarantine_multi_database_generation(
                                        database_index,
                                        &routes,
                                        &hosted_mcp,
                                        &hosted_http,
                                        &mut graphs,
                                    )
                                    .await?;
                                }
                            }
                            continue;
                        }
                        let replacement = replace_multi_database_generation(
                            &config,
                            started_at,
                            database_index,
                            trigger,
                            &routes,
                            &mut hosted_mcp,
                            &mut hosted_http,
                            &mut graphs,
                            recovery,
                        )
                        .await;
                        if replacement.is_ok() {
                            monitors.push(spawn_multi_runtime_monitor(
                                database_index,
                                graphs[database_index].generation,
                                graphs[database_index].routing.clone(),
                                event_sender.clone(),
                            ));
                        } else {
                            quarantine_multi_database_generation(
                                database_index,
                                &routes,
                                &hosted_mcp,
                                &hosted_http,
                                &mut graphs,
                            )
                            .await?;
                        }
                        continue;
                    }
                }
            }
        };
        break selected;
    };
    drop(shutdown_thread);
    for monitor in monitors {
        monitor.abort();
    }
    for completion in activating_completions {
        completion.cancel_and_join().await;
    }
    if let Some(hosted) = hosted_mcp.as_mut() {
        hosted.begin_shutdown();
    }
    if let Some(hosted) = hosted_http.as_mut() {
        hosted.begin_shutdown();
    }
    for graph in &mut graphs {
        crate::hibernation::prepare_for_offline_or_shutdown(graph);
        graph.lifecycle.stop();
        if let Some(graph) = graph.graph.as_ref() {
            graph
                .begin_transport_shutdown()
                .map_err(|_| DaemonError::NotificationShutdown)?;
        }
    }
    let writer_evidence = graphs
        .iter()
        .filter_map(|graph| graph.graph.as_ref())
        .map(RunningProductionGraph::writer_evidence_snapshot)
        .collect::<Vec<_>>();
    let completion_lane_evidence = graphs
        .iter()
        .filter_map(|graph| graph.graph.as_ref())
        .map(RunningProductionGraph::completion_lane_evidence_snapshot)
        .collect::<Vec<_>>();
    if !matches!(stop, MultiDatabaseStop::TransportEnded) {
        transport.drain_after_signal().await?;
    }
    if let Some(hosted) = hosted_mcp.as_mut() {
        hosted
            .drain_after_signal()
            .await
            .map_err(DaemonError::McpStop)?;
    }
    if let Some(hosted) = hosted_http.as_mut() {
        hosted
            .drain_after_signal()
            .await
            .map_err(DaemonError::HttpStop)?;
    }
    let mut graph_shutdown = Ok(());
    for graph in graphs {
        let result = graph.shutdown().await;
        graph_shutdown = graph_shutdown.and(result);
    }
    graph_shutdown?;
    if matches!(stop, MultiDatabaseStop::Clean) {
        let stdout = io::stdout();
        let mut stdout = stdout.lock();
        for snapshot in &writer_evidence {
            let line = riffdb_observability::format_writer_evidence_v1_line(snapshot);
            let _ = writeln!(stdout, "{line}");
        }
        for snapshot in &completion_lane_evidence {
            let line = riffdb_observability::format_completion_lane_evidence_v1_line(snapshot);
            let _ = writeln!(stdout, "{line}");
        }
        let _ = stdout.flush();
    }
    match stop {
        MultiDatabaseStop::Clean => Ok(()),
        MultiDatabaseStop::TransportEnded => Err(DaemonError::TransportEnded),
        MultiDatabaseStop::McpEnded => Err(DaemonError::McpTransportEnded),
        MultiDatabaseStop::HttpEnded => Err(DaemonError::HttpTransportEnded),
    }
}

pub(crate) fn spawn_multi_runtime_monitor(
    database_index: usize,
    generation: u64,
    routing: RuntimeRoutingState,
    events: tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
) -> TokioJoinHandle<()> {
    tokio::spawn(async move {
        let _reason = routing.stopped().await;
        let _ = events
            .send(MultiDatabaseEvent::RuntimeStopped {
                database_index,
                generation,
            })
            .await;
    })
}

/// The first and largest waits before a follower restart that decided
/// nothing yet is retried.
const FOLLOWER_RESTART_RETRY_INITIAL: Duration = Duration::from_millis(250);
const FOLLOWER_RESTART_RETRY_MAXIMUM: Duration = Duration::from_secs(5);

/// Restarts a stopped generation as a follower over its store (ADR-0410
/// decision 2, Amendment 9 decision 6). A start that decided nothing yet,
/// such as a deposed primary's probe its designee answers `UNAVAILABLE`, is
/// retried after a bounded backoff through the server loop, which it never
/// holds for longer than one bounded attempt; the generation stays offline,
/// serving no read, until a start succeeds. Any other failure leaves it
/// quarantined.
#[allow(clippy::too_many_arguments)]
async fn restart_follower_generation(
    config: &ServerConfig,
    database_index: usize,
    attempt: u32,
    graphs: &mut [MultiDatabaseGraph],
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    monitors: &mut Vec<TokioJoinHandle<()>>,
    event_sender: &tokio::sync::mpsc::Sender<MultiDatabaseEvent>,
) {
    let Some(graph) = graphs.get_mut(database_index) else {
        return;
    };
    let restarted = match config
        .databases()
        .iter()
        .find(|db| db.alias() == &graph.alias)
        .cloned()
    {
        Some(database) => {
            promotion::designated::restore_follower(
                config,
                &database,
                graph,
                routes,
                hosted_mcp,
                hosted_http,
            )
            .await
        }
        None => Err(DaemonError::MaintenanceDriver),
    };
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::observe(&format!(
        "follower-restarted\t{:?}",
        restarted.as_ref().map(|_| ()).map_err(DaemonError::kind)
    ));
    match restarted {
        Ok(()) => {
            if let Some(mut promo_rx) = graph.promotion_receiver.take() {
                let sender = event_sender.clone();
                monitors.push(tokio::spawn(async move {
                    while let Some(trigger) = promo_rx.recv().await {
                        if sender
                            .send(MultiDatabaseEvent::Promotion {
                                database_index,
                                trigger,
                            })
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                }));
                monitors.push(spawn_multi_runtime_monitor(
                    database_index,
                    graph.generation,
                    graph.routing.clone(),
                    event_sender.clone(),
                ));
            }
        }
        Err(DaemonError::Replication(failure)) if follower::start_retried(failure) => {
            let wait = FOLLOWER_RESTART_RETRY_INITIAL
                .saturating_mul(2_u32.saturating_pow(attempt.min(8)))
                .min(FOLLOWER_RESTART_RETRY_MAXIMUM);
            let (sender, generation) = (event_sender.clone(), graph.generation);
            monitors.push(tokio::spawn(async move {
                tokio::time::sleep(wait).await;
                let _ = sender
                    .send(MultiDatabaseEvent::RetryFollowerRestart {
                        database_index,
                        generation,
                        attempt: attempt.saturating_add(1),
                    })
                    .await;
            }));
        }
        Err(_) => {}
    }
}

async fn quarantine_multi_database_generation(
    database_index: usize,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &Option<HostedMcp>,
    hosted_http: &Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
) -> Result<(), DaemonError> {
    let generation = graphs
        .get_mut(database_index)
        .ok_or(DaemonError::RuntimeStopped)?;
    if generation.deprovisioned {
        return Ok(());
    }
    crate::hibernation::prepare_for_offline_or_shutdown(generation);
    generation.generation = generation
        .generation
        .checked_add(1)
        .ok_or(DaemonError::RuntimeStopped)?;
    if let Some(cutover_route) = generation.cutover_route.take() {
        cutover_route.stop();
    }
    generation.lifecycle.stop();
    let routing = RuntimeRoutingState::new();
    let (offline_service, _offline_activator, offline_issuer) =
        RiffDbService::begin_initialization();
    let offline_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        offline_service,
        offline_issuer,
        routing.clone(),
        Arc::clone(&generation.maintenance_lifecycle),
    ));
    let offline_route: Arc<dyn GrpcLifecycleRoute> = offline_lifecycle.clone();
    routes
        .replace(&generation.alias, offline_route)
        .map_err(|_| DaemonError::GrpcConfiguration)?;
    if let Some(hosted_mcp) = hosted_mcp {
        hosted_mcp
            .suspend(&generation.alias)
            .map_err(DaemonError::McpStart)?;
    }
    if let Some(hosted_http) = hosted_http {
        hosted_http
            .suspend(&generation.alias)
            .map_err(DaemonError::HttpStart)?;
    }
    if let Some(graph) = generation.graph.take() {
        let _ = graph.begin_transport_shutdown();
        let _ = graph.shutdown().await;
    }
    if let Some(follower) = generation.follower.take() {
        let _ = follower.shutdown().await;
    }
    generation.lifecycle = offline_lifecycle;
    generation.routing = routing;
    #[cfg(feature = "test-fixtures")]
    crate::control_plane_host::fixture::hold_maintenance().await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn await_multi_restore_retry(
    config: &ServerConfig,
    database: &DatabaseConfig,
    startup: crate::startup::CheckedRedbStartup,
    receipt: ResumableMaintenanceReceipt,
    digest_keys: &ProductionDigestKeys,
    clocks: &ProductionWallClocks,
    identifiers: &ProductionIdentifierSources,
    lifecycle: Arc<ProductionLifecycleRoute>,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    maintenance: MaintenanceController,
    maintenance_receiver: &mut tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
    routes: &GrpcDatabaseRoutes,
    process_signal: &mut ProductionShutdownSignal,
    transport: &mut HostedGrpc,
    recovery: &MaintenanceRecoveryController,
) -> Result<Option<MultiInitialRecovery>, DaemonError> {
    let operation_id = receipt.operation_id();
    let input_hash = receipt.input_hash();
    let routing = lifecycle.runtime_routing();
    // The narrow retry host discards the validated startup, so the target's
    // durable fence must be captured before the handoff. Without it the restore
    // driver has no monotonicity evidence if the target becomes unreadable.
    let retained_target_history_incarnation =
        Some(startup.retained_metadata().history_incarnation());
    let retry_host = RunningRestoreRetryHost::start(
        startup,
        operation_id,
        input_hash,
        digest_keys,
        config,
        database.environment(),
        clocks,
        maintenance.clone(),
        lifecycle,
        identifiers,
    )
    .map_err(DaemonError::RestoreRetryHostStart)?;

    let trigger = tokio::select! {
        signal = process_signal.received() => RestoreRetryProcessTrigger::Signal(signal),
        _reason = routing.stopped() => RestoreRetryProcessTrigger::Runtime,
        completion = &mut transport.task => RestoreRetryProcessTrigger::Transport(completion),
        maintenance = maintenance_receiver.recv() => {
            RestoreRetryProcessTrigger::Maintenance(maintenance)
        },
    };
    let RestoreRetryProcessTrigger::Maintenance(Some(
        mut trigger @ (MaintenanceTrigger::RestoreBackup { .. }
        | MaintenanceTrigger::RestoreArchivedBackup { .. }),
    )) = trigger
    else {
        retry_host.begin_transport_shutdown();
        let host_result = retry_host.shutdown().await;
        host_result.map_err(DaemonError::RestoreRetryHostShutdown)?;
        return match trigger {
            RestoreRetryProcessTrigger::Signal(signal) => {
                signal.map_err(DaemonError::ShutdownSignal)?;
                Ok(None)
            }
            RestoreRetryProcessTrigger::Transport(completion) => {
                classify_transport_completion(&completion)?;
                Err(DaemonError::TransportEnded)
            }
            RestoreRetryProcessTrigger::Runtime
            | RestoreRetryProcessTrigger::Maintenance(None)
            | RestoreRetryProcessTrigger::Maintenance(Some(_)) => Err(DaemonError::RuntimeStopped),
        };
    };

    trigger
        .wait_for_start_ready()
        .await
        .map_err(|()| DaemonError::MaintenanceDriver)?;
    retry_host.begin_transport_shutdown();
    retry_host
        .shutdown()
        .await
        .map_err(DaemonError::RestoreRetryHostShutdown)?;
    let (offline_service, _offline_activator, offline_issuer) =
        RiffDbService::begin_initialization();
    let offline_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        offline_service,
        offline_issuer,
        RuntimeRoutingState::new(),
        Arc::clone(&maintenance_lifecycle),
    ));
    let offline_route: Arc<dyn GrpcLifecycleRoute> = offline_lifecycle;
    routes
        .replace(database.alias(), offline_route)
        .map_err(|_| DaemonError::GrpcConfiguration)?;
    if trigger.offline_operation_id() != Some(operation_id) {
        maintenance_lifecycle.fail_closed(operation_id);
        return Err(DaemonError::MaintenanceDriver);
    }

    let prepared = GenerationInputs::load(config)?;
    let request = normal_driver_request(trigger)?;
    let success = {
        let storage = maintenance.storage();
        let mut storage_slot = storage
            .write()
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        let mut storage = storage_slot
            .ordinary_mut()
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        mark_offline(&mut storage, &maintenance_lifecycle, operation_id)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        let dependencies = maintenance_driver_dependencies(
            config,
            database.environment(),
            &prepared.startup_inputs,
            &prepared.digest_keys,
            &prepared.identifiers,
            &prepared.clocks,
            recovery,
            retained_target_history_incarnation,
            None,
        )?;
        run_offline_maintenance(&mut storage, &maintenance_lifecycle, &dependencies, request)
            .map_err(|_| DaemonError::MaintenanceDriver)?
    };
    let (_receipt, startup) = success.into_parts();
    Ok(Some(MultiInitialRecovery {
        operation_id,
        startup,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn await_multi_recovery(
    config: &ServerConfig,
    database: &DatabaseConfig,
    identifiers: &ProductionIdentifierSources,
    lifecycle: Arc<ProductionLifecycleRoute>,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    maintenance: MaintenanceController,
    maintenance_receiver: &mut tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
    process_signal: &mut ProductionShutdownSignal,
    transport: &mut HostedGrpc,
    recovery: &MaintenanceRecoveryController,
) -> Result<Option<MultiInitialRecovery>, DaemonError> {
    let routing = lifecycle.runtime_routing();
    let recovery_host = RunningRecoveryHost::start(maintenance.clone(), lifecycle, identifiers)
        .map_err(DaemonError::RecoveryHostStart)?;

    loop {
        let trigger = tokio::select! {
            signal = process_signal.received() => RecoveryProcessTrigger::Signal(signal),
            _reason = routing.stopped() => RecoveryProcessTrigger::Runtime,
            completion = &mut transport.task => RecoveryProcessTrigger::Transport(completion),
            maintenance = maintenance_receiver.recv() => {
                RecoveryProcessTrigger::Maintenance(maintenance)
            },
        };
        let RecoveryProcessTrigger::Maintenance(Some(MaintenanceTrigger::RecoveryRestore {
            restore,
            completion,
        })) = trigger
        else {
            recovery_host.begin_transport_shutdown();
            let host_result = recovery_host.shutdown().await;
            host_result.map_err(DaemonError::RecoveryHostShutdown)?;
            return match trigger {
                RecoveryProcessTrigger::Signal(signal) => {
                    signal.map_err(DaemonError::ShutdownSignal)?;
                    Ok(None)
                }
                RecoveryProcessTrigger::Transport(completion) => {
                    classify_transport_completion(&completion)?;
                    Err(DaemonError::TransportEnded)
                }
                RecoveryProcessTrigger::Runtime
                | RecoveryProcessTrigger::Maintenance(None)
                | RecoveryProcessTrigger::Maintenance(Some(_)) => Err(DaemonError::RuntimeStopped),
            };
        };

        let operation_id = restore.request().operation_id();
        let prepared = match GenerationInputs::load(config) {
            Ok(prepared) => prepared,
            Err(_) => {
                if maintenance_lifecycle
                    .release_recovery_restore(operation_id)
                    .is_err()
                {
                    let _ =
                        completion.complete(Err(RecoveryOfflineMaintenancePortError::Integrity));
                    recovery_host.begin_transport_shutdown();
                    recovery_host
                        .shutdown()
                        .await
                        .map_err(DaemonError::RecoveryHostShutdown)?;
                    return Err(DaemonError::MaintenanceDriver);
                }
                let _ = completion.complete(Err(RecoveryOfflineMaintenancePortError::Unavailable));
                continue;
            }
        };
        let (_request_id, request, credential) = restore.into_parts();
        let attempt = {
            let storage = maintenance.storage();
            match storage.write() {
                Err(poisoned) => {
                    drop(poisoned.into_inner());
                    maintenance_lifecycle.fail_closed(operation_id);
                    RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::Integrity)
                }
                Ok(mut storage_slot) => {
                    if storage_slot.ordinary_ref().is_err() {
                        drop(storage_slot);
                        maintenance_lifecycle.fail_closed(operation_id);
                        RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::Unavailable)
                    } else {
                        let mut storage = storage_slot
                            .ordinary_mut()
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                        match crate::maintenance_driver::recovery_request_matches(
                            &mut storage,
                            &request,
                        ) {
                            Ok(false) => {
                                if maintenance_lifecycle
                                    .release_recovery_restore(operation_id)
                                    .is_err()
                                {
                                    RecoveryAttempt::Stop(
                                        RecoveryOfflineMaintenancePortError::Integrity,
                                    )
                                } else {
                                    RecoveryAttempt::Retry(
                                        RecoveryOfflineMaintenancePortError::InputMismatch,
                                    )
                                }
                            }
                            Err(_) => {
                                maintenance_lifecycle.fail_closed(operation_id);
                                RecoveryAttempt::Stop(
                                    RecoveryOfflineMaintenancePortError::OutcomeUnknown,
                                )
                            }
                            Ok(_) => match maintenance_driver_dependencies(
                                config,
                                database.environment(),
                                &prepared.startup_inputs,
                                &prepared.digest_keys,
                                &prepared.identifiers,
                                &prepared.clocks,
                                recovery,
                                None,
                                None,
                            ) {
                                Ok(dependencies) => match run_recovery_restore(
                                    &mut storage,
                                    &maintenance_lifecycle,
                                    &dependencies,
                                    RecoveryMaintenanceDriverRequest::new(request, credential),
                                ) {
                                    Ok(success) => RecoveryAttempt::Succeeded(Box::new(success)),
                                    Err(failure) => classify_recovery_driver_failure(
                                        &maintenance_lifecycle,
                                        operation_id,
                                        failure,
                                    ),
                                },
                                Err(_) => {
                                    maintenance_lifecycle.fail_closed(operation_id);
                                    RecoveryAttempt::Stop(
                                        RecoveryOfflineMaintenancePortError::Integrity,
                                    )
                                }
                            },
                        }
                    }
                }
            }
        };

        match attempt {
            RecoveryAttempt::Retry(error) => {
                let _ = completion.complete(Err(error));
            }
            RecoveryAttempt::Refused(result) => {
                let _ = completion.complete(Ok(result));
            }
            RecoveryAttempt::Stop(error) => {
                let _ = completion.complete(Err(error));
                recovery_host.begin_transport_shutdown();
                recovery_host
                    .shutdown()
                    .await
                    .map_err(DaemonError::RecoveryHostShutdown)?;
                return Err(DaemonError::MaintenanceDriver);
            }
            RecoveryAttempt::Terminal(result) => {
                let _ = completion.complete(Ok(result));
                recovery_host.begin_transport_shutdown();
                recovery_host
                    .shutdown()
                    .await
                    .map_err(DaemonError::RecoveryHostShutdown)?;
                return Err(DaemonError::MaintenanceDriver);
            }
            RecoveryAttempt::Succeeded(success) => {
                let (receipt, startup) = (*success).into_parts();
                let result = terminal_restore_result(&receipt)?;
                let _ = completion.complete(Ok(result));
                recovery_host.begin_transport_shutdown();
                recovery_host
                    .shutdown()
                    .await
                    .map_err(DaemonError::RecoveryHostShutdown)?;
                return Ok(Some(MultiInitialRecovery {
                    operation_id,
                    startup,
                }));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn replace_multi_database_generation(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    database_index: usize,
    mut trigger: MaintenanceTrigger,
    routes: &GrpcDatabaseRoutes,
    hosted_mcp: &mut Option<HostedMcp>,
    hosted_http: &mut Option<HostedHttp>,
    graphs: &mut [MultiDatabaseGraph],
    recovery: &MaintenanceRecoveryController,
) -> Result<(), DaemonError> {
    let generation = graphs
        .get_mut(database_index)
        .ok_or(DaemonError::MaintenanceDriver)?;
    if generation.deprovisioned {
        return Ok(());
    }
    let database = config
        .databases()
        .iter()
        .find(|db| db.alias() == &generation.alias)
        .ok_or(DaemonError::MaintenanceDriver)?;
    trigger
        .wait_for_start_ready()
        .await
        .map_err(|()| DaemonError::MaintenanceDriver)?;
    if generation.maintenance_lifecycle.online_execution_enabled()
        && let MaintenanceTrigger::CreateBackup { request, .. } = &trigger
    {
        let operation_id = request.operation_id();
        let shared_ports = generation
            .graph
            .as_ref()
            .ok_or(DaemonError::MaintenanceDriver)?
            .shared_read_ports();
        let storage = generation
            .maintenance
            .as_ref()
            .ok_or(DaemonError::MaintenanceDriver)?
            .storage();
        let maintenance_lifecycle = Arc::clone(&generation.maintenance_lifecycle);
        tokio::task::spawn_blocking(move || {
            let mut storage_slot = storage
                .write_for_online_task(operation_id)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let mut storage = storage_slot
                .ordinary_mut()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            run_online_create_backup(
                &mut storage,
                &shared_ports,
                &maintenance_lifecycle,
                operation_id,
            )
            .map_err(|_| DaemonError::MaintenanceDriver)
        })
        .await
        .map_err(|_| DaemonError::MaintenanceDriver)??;
        return Ok(());
    }
    if generation.maintenance_lifecycle.online_execution_enabled()
        && let MaintenanceTrigger::StorageScrub { request, .. } = &trigger
    {
        let operation_id = request.operation_id();
        let prepared = GenerationInputs::load(config)?;
        let startup_inputs = prepared.startup_inputs;
        let graph = generation
            .graph
            .as_ref()
            .ok_or(DaemonError::MaintenanceDriver)?;
        let shared_ports = graph.shared_read_ports();
        let storage = generation
            .maintenance
            .as_ref()
            .ok_or(DaemonError::MaintenanceDriver)?
            .storage();
        let maintenance_lifecycle = Arc::clone(&generation.maintenance_lifecycle);
        let scrub_clean = tokio::task::spawn_blocking(move || {
            let mut storage_slot = storage
                .write_for_online_task(operation_id)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let mut storage = storage_slot
                .ordinary_mut()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            run_online_storage_scrub(
                &mut storage,
                &shared_ports,
                &maintenance_lifecycle,
                startup_inputs,
                operation_id,
            )
            .map_err(|_| DaemonError::MaintenanceDriver)
        })
        .await
        .map_err(|_| DaemonError::MaintenanceDriver)??;
        if !scrub_clean && let Some(graph) = generation.graph.as_ref() {
            graph.record_online_scrub_failure();
        }
        return Ok(());
    }
    if generation.maintenance_lifecycle.online_execution_enabled()
        && let MaintenanceTrigger::OnlineContractMigrationApply { .. } = &trigger
    {
        return Err(DaemonError::MaintenanceDriver);
    }
    let offline_operation_id = trigger.offline_operation_id();
    let migration_operation_id = trigger.migration_operation_id();
    if offline_operation_id.is_some() == migration_operation_id.is_some() {
        return Err(DaemonError::MaintenanceDriver);
    }
    let mut prepared_online_restore = None;
    let mut unconsumed_trigger = Some(trigger);
    if generation.maintenance_lifecycle.online_execution_enabled()
        && matches!(
            unconsumed_trigger.as_ref(),
            Some(
                MaintenanceTrigger::RestoreBackup { .. }
                    | MaintenanceTrigger::RestoreArchivedBackup { .. }
            )
        )
    {
        let trigger = unconsumed_trigger
            .take()
            .ok_or(DaemonError::MaintenanceDriver)?;
        let operation_id = offline_operation_id.ok_or(DaemonError::MaintenanceDriver)?;
        let MaintenanceDriverRequest::RestoreBackup { credential, .. } =
            normal_driver_request(trigger)?
        else {
            return Err(DaemonError::MaintenanceDriver);
        };
        let prepared_inputs = GenerationInputs::load(config)?;
        let environment = database.environment().clone();
        let config_clone = config.clone();
        let storage = generation
            .maintenance
            .as_ref()
            .ok_or(DaemonError::MaintenanceDriver)?
            .storage();
        let maintenance_lifecycle = Arc::clone(&generation.maintenance_lifecycle);
        let retained_target_history_incarnation =
            generation.lifecycle.retained_history_incarnation();
        let retained_metrics = generation
            .graph
            .as_ref()
            .map(RunningProductionGraph::metrics);
        let stage_outcome = tokio::task::spawn_blocking(move || {
            let recovery = MaintenanceRecoveryController::disabled();
            let mut storage_slot = storage
                .write_for_online_task(operation_id)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let mut storage = storage_slot
                .ordinary_mut()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let dependencies = maintenance_driver_dependencies(
                &config_clone,
                &environment,
                &prepared_inputs.startup_inputs,
                &prepared_inputs.digest_keys,
                &prepared_inputs.identifiers,
                &prepared_inputs.clocks,
                &recovery,
                retained_target_history_incarnation,
                retained_metrics,
            )?;
            prepare_online_restore_stage(
                &mut storage,
                &maintenance_lifecycle,
                &dependencies,
                operation_id,
                credential,
            )
            .map_err(|_| DaemonError::MaintenanceDriver)
        })
        .await
        .map_err(|_| DaemonError::MaintenanceDriver)??;
        match stage_outcome {
            OnlineRestorePreparation::FailedReady => return Ok(()),
            OnlineRestorePreparation::ReadyForCutover(prepared) => {
                prepared_online_restore = Some(*prepared);
            }
        }
    }
    crate::hibernation::prepare_for_offline_or_shutdown(generation);
    generation.generation = generation
        .generation
        .checked_add(1)
        .ok_or(DaemonError::MaintenanceDriver)?;
    let retained_target_history_incarnation = generation.lifecycle.retained_history_incarnation();
    let retained_metrics = generation
        .graph
        .as_ref()
        .map(RunningProductionGraph::metrics);
    if let Some(cutover_route) = generation.cutover_route.take() {
        cutover_route.stop();
    }
    generation.lifecycle.stop();
    let (offline_service, _offline_activator, offline_issuer) =
        RiffDbService::begin_initialization();
    let offline_lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        offline_service,
        offline_issuer,
        RuntimeRoutingState::new(),
        Arc::clone(&generation.maintenance_lifecycle),
    ));
    let offline_route: Arc<dyn GrpcLifecycleRoute> = offline_lifecycle.clone();
    routes
        .replace(&generation.alias, offline_route)
        .map_err(|_| DaemonError::GrpcConfiguration)?;
    generation.lifecycle = offline_lifecycle;
    if let Some(hosted_mcp) = hosted_mcp.as_ref() {
        hosted_mcp
            .suspend(&generation.alias)
            .map_err(DaemonError::McpStart)?;
    }
    if let Some(hosted_http) = hosted_http.as_ref() {
        hosted_http
            .suspend(&generation.alias)
            .map_err(DaemonError::HttpStart)?;
    }
    let graph = generation
        .graph
        .take()
        .ok_or(DaemonError::MaintenanceDriver)?;
    graph
        .begin_transport_shutdown()
        .map_err(|_| DaemonError::NotificationShutdown)?;
    graph
        .shutdown_for_maintenance(recovery)
        .await
        .map_err(DaemonError::GraphShutdown)?;
    recovery.reached(MaintenanceRecoveryBoundary::DatabaseClosed);

    let prepared = GenerationInputs::load(config)?;
    let maintenance = generation
        .maintenance
        .as_ref()
        .ok_or(DaemonError::MaintenanceDriver)?
        .clone();
    let startup = {
        let storage = maintenance.storage();
        let mut storage_slot = storage
            .write()
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        let mut storage = storage_slot
            .ordinary_mut()
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        if let Some(operation_id) = migration_operation_id {
            generation
                .maintenance_lifecycle
                .mark_migration_offline(operation_id)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let receipt = storage
                .ordinary_ref()
                .read_contract_migration_receipt(operation_id)
                .map_err(DaemonError::MaintenanceStorage)?
                .ok_or(DaemonError::MaintenanceDriver)?;
            let build = contract_migration_backup_build_metadata()
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            let database_ids = prepared.identifiers.database_ids();
            let inputs = MigrationDriverInputs {
                startup: prepared.startup_inputs.clone(),
                database_ids: &database_ids,
                commit_profile: config.redb_commit_profile(),
                build: &build,
            };
            let (_, startup) = drive_contract_migration(storage.ordinary_ref(), receipt, &inputs)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            generation
                .maintenance_lifecycle
                .mark_migration_validating(operation_id)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            startup
        } else if let Some(prepared_restore) = prepared_online_restore {
            let dependencies = maintenance_driver_dependencies(
                config,
                database.environment(),
                &prepared.startup_inputs,
                &prepared.digest_keys,
                &prepared.identifiers,
                &prepared.clocks,
                recovery,
                retained_target_history_incarnation,
                retained_metrics,
            )?;
            complete_prepared_online_restore(
                &mut storage,
                &generation.maintenance_lifecycle,
                &dependencies,
                prepared_restore,
            )
            .map_err(|_| DaemonError::MaintenanceDriver)?
            .into_parts()
            .1
        } else {
            let operation_id = offline_operation_id.ok_or(DaemonError::MaintenanceDriver)?;
            let trigger = unconsumed_trigger.ok_or(DaemonError::MaintenanceDriver)?;
            let request = normal_driver_request(trigger)?;
            mark_offline(
                &mut storage,
                &generation.maintenance_lifecycle,
                operation_id,
            )
            .map_err(|_| DaemonError::MaintenanceDriver)?;
            let dependencies = maintenance_driver_dependencies(
                config,
                database.environment(),
                &prepared.startup_inputs,
                &prepared.digest_keys,
                &prepared.identifiers,
                &prepared.clocks,
                recovery,
                retained_target_history_incarnation,
                retained_metrics,
            )?;
            run_offline_maintenance(
                &mut storage,
                &generation.maintenance_lifecycle,
                &dependencies,
                request,
            )
            .map_err(|_| DaemonError::MaintenanceDriver)?
            .into_parts()
            .1
        }
    };

    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let routing = RuntimeRoutingState::new();
    let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        routing.clone(),
        Arc::clone(&generation.maintenance_lifecycle),
    ));
    let build = build_info(&startup)?;
    let graph = ProductionGraphBuilder::new(
        startup,
        activator,
        prepared.digest_keys,
        config,
        database,
        started_at,
        build,
        prepared.identifiers,
        prepared.clocks,
        lifecycle.clone(),
        maintenance.clone(),
    )
    .with_demotion(generation._demotion.clone())
    .build()
    .map_err(DaemonError::GraphBuild)?;
    let new_cutover_route = generation
        .hibernatable
        .is_none()
        .then(|| crate::cutover_hold_gate::CutoverHoldRoute::new(graph.active_generation_routes()));
    if let Some(hibernatable) = generation.hibernatable.as_ref() {
        hibernatable.install_active(graph.active_generation_routes());
    }
    if let Some(hosted_mcp) = hosted_mcp.as_ref() {
        let dependencies = graph
            .hosted_mcp_dependencies()
            .ok_or(DaemonError::McpDependencies)?;
        let dependencies = if let Some(hibernatable) = generation.hibernatable.as_ref() {
            hibernatable.wrap_hosted_mcp_dependencies(dependencies)
        } else if let Some(cutover_route) = new_cutover_route.as_ref() {
            cutover_route.wrap_hosted_mcp_dependencies(dependencies)
        } else {
            dependencies
        };
        hosted_mcp
            .replace(&generation.alias, dependencies)
            .map_err(DaemonError::McpStart)?;
    }
    if let Some(hosted_http) = hosted_http.as_ref() {
        let dependencies = graph.hosted_http_dependencies();
        let dependencies = if let Some(hibernatable) = generation.hibernatable.as_ref() {
            hibernatable.wrap_hosted_http_dependencies(dependencies)
        } else if let Some(cutover_route) = new_cutover_route.as_ref() {
            cutover_route.wrap_hosted_http_dependencies(dependencies)
        } else {
            dependencies
        };
        hosted_http
            .replace(&generation.alias, dependencies)
            .map_err(DaemonError::HttpStart)?;
    }
    let route: Arc<dyn GrpcLifecycleRoute> =
        if let Some(hibernatable) = generation.hibernatable.as_ref() {
            hibernatable.clone()
        } else if let Some(cutover_route) = new_cutover_route.as_ref() {
            cutover_route.clone()
        } else {
            lifecycle.clone()
        };
    routes
        .replace(&generation.alias, route)
        .map_err(|_| DaemonError::GrpcConfiguration)?;
    if let Some(operation_id) = migration_operation_id {
        generation
            .maintenance_lifecycle
            .finish_migration_ready(operation_id)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        maintenance
            .finish_migration(operation_id)
            .map_err(|()| DaemonError::MaintenanceDriver)?;
    } else {
        generation
            .maintenance_lifecycle
            .finish_ready(offline_operation_id.ok_or(DaemonError::MaintenanceDriver)?)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
    }
    generation.cutover_route = new_cutover_route;
    generation.graph = Some(graph);
    generation.lifecycle = lifecycle;
    generation.routing = routing;
    Ok(())
}

async fn shutdown_multi_before_ready(
    transport: &mut Option<HostedGrpc>,
    mut graphs: Vec<MultiDatabaseGraph>,
) -> Result<(), DaemonError> {
    for graph in &mut graphs {
        crate::hibernation::prepare_for_offline_or_shutdown(graph);
        graph.lifecycle.stop();
        if let Some(graph) = graph.graph.as_ref() {
            let _ = graph.begin_transport_shutdown();
        }
    }
    if let Some(transport) = transport.as_mut() {
        transport.drain_after_signal().await?;
    }
    let mut graph_shutdown = Ok(());
    for graph in graphs {
        let result = graph.shutdown().await;
        graph_shutdown = graph_shutdown.and(result);
    }
    graph_shutdown?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_ready_generations(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    mut generation: ReadyGeneration,
    publish_initial: bool,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    maintenance: MaintenanceController,
    maintenance_receiver: &mut tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
    process_signal: &mut ProductionShutdownSignal,
    recovery: &MaintenanceRecoveryController,
) -> Result<(), DaemonError> {
    if process_signal
        .take_pending()
        .await
        .map_err(DaemonError::ShutdownSignal)?
    {
        generation.cutover_route.stop();
        shutdown_before_ready(
            generation.graph,
            &mut generation.transport,
            &mut generation.hosted_mcp,
            &mut generation.hosted_http,
        )
        .await?;
        return Ok(());
    }
    if publish_initial && let Err(source) = publish_readiness(generation.transport.endpoint()) {
        generation.cutover_route.stop();
        shutdown_before_ready(
            generation.graph,
            &mut generation.transport,
            &mut generation.hosted_mcp,
            &mut generation.hosted_http,
        )
        .await?;
        return Err(source);
    }
    let (shutdown, stdin_thread) = match spawn_shutdown_reader() {
        Ok(reader) => reader,
        Err(source) => {
            shutdown_before_ready(
                generation.graph,
                &mut generation.transport,
                &mut generation.hosted_mcp,
                &mut generation.hosted_http,
            )
            .await?;
            return Err(source);
        }
    };
    let listener_config = generation.transport.rebind_config();
    let mut shutdown = Some(shutdown);
    let mut stdin_thread = Some(stdin_thread);
    let mut retained_hosted_mcp = generation.hosted_mcp.take();

    loop {
        let retained_target_history_incarnation = generation.graph.retained_history_incarnation();
        let retained_metrics = Some(generation.graph.metrics());
        let demotion_handle = generation.demotion.clone();
        let mut demotion_rx = generation.demotion_receiver.take();
        let completion = match supervise_ready_process(
            config,
            started_at,
            generation.graph,
            generation.routing,
            &generation.cutover_route,
            generation.transport,
            &mut retained_hosted_mcp,
            generation.hosted_http,
            &mut shutdown,
            &mut stdin_thread,
            process_signal,
            &maintenance_lifecycle,
            &maintenance,
            maintenance_receiver,
            demotion_handle,
            &mut demotion_rx,
            recovery,
        )
        .await
        {
            Ok(completion) => completion,
            Err(source) => {
                if let Some(mut hosted) = retained_hosted_mcp.take() {
                    let _ = hosted.drain_after_signal().await;
                }
                return Err(source);
            }
        };
        let (offline_operation_id, migration_operation_id, prepared_online_restore, trigger) =
            match completion {
                ReadyProcessCompletion::Stopped => return Ok(()),
                ReadyProcessCompletion::NextGeneration(mut next) => {
                    retained_hosted_mcp = next.hosted_mcp.take();
                    generation = *next;
                    continue;
                }
                ReadyProcessCompletion::OnlineRestoreCutover(prepared) => {
                    (Some(prepared.operation_id()), None, Some(*prepared), None)
                }
                ReadyProcessCompletion::Maintenance(trigger) => {
                    let offline_operation_id = trigger.offline_operation_id();
                    let migration_operation_id = trigger.migration_operation_id();
                    if offline_operation_id.is_some() == migration_operation_id.is_some() {
                        if let Some(mut hosted) = retained_hosted_mcp.take() {
                            let _ = hosted.drain_after_signal().await;
                        }
                        return Err(DaemonError::MaintenanceDriver);
                    }
                    (
                        offline_operation_id,
                        migration_operation_id,
                        None,
                        Some(trigger),
                    )
                }
            };
        let driver_step =
            (|| -> Result<(GenerationInputs, crate::startup::CheckedRedbStartup), DaemonError> {
                let prepared = GenerationInputs::load(config)?;
                let startup = {
                    let storage = maintenance.storage();
                    let mut storage_slot = storage
                        .write()
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    let mut storage = storage_slot
                        .ordinary_mut()
                        .map_err(|_| DaemonError::MaintenanceDriver)?;
                    if let Some(operation_id) = migration_operation_id {
                        maintenance_lifecycle
                            .mark_migration_offline(operation_id)
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                        let receipt = storage
                            .ordinary_ref()
                            .read_contract_migration_receipt(operation_id)
                            .map_err(DaemonError::MaintenanceStorage)?
                            .ok_or(DaemonError::MaintenanceDriver)?;
                        let build = contract_migration_backup_build_metadata()
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                        let database_ids = prepared.identifiers.database_ids();
                        let inputs = MigrationDriverInputs {
                            startup: prepared.startup_inputs.clone(),
                            database_ids: &database_ids,
                            commit_profile: config.redb_commit_profile(),
                            build: &build,
                        };
                        let (_, startup) =
                            drive_contract_migration(storage.ordinary_ref(), receipt, &inputs)
                                .map_err(|_| DaemonError::MaintenanceDriver)?;
                        maintenance_lifecycle
                            .mark_migration_validating(operation_id)
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                        startup
                    } else if let Some(prepared_restore) = prepared_online_restore {
                        let dependencies = maintenance_driver_dependencies(
                            config,
                            config.environment(),
                            &prepared.startup_inputs,
                            &prepared.digest_keys,
                            &prepared.identifiers,
                            &prepared.clocks,
                            recovery,
                            retained_target_history_incarnation,
                            retained_metrics,
                        )?;
                        complete_prepared_online_restore(
                            &mut storage,
                            &maintenance_lifecycle,
                            &dependencies,
                            prepared_restore,
                        )
                        .map_err(|_| DaemonError::MaintenanceDriver)?
                        .into_parts()
                        .1
                    } else {
                        let operation_id =
                            offline_operation_id.ok_or(DaemonError::MaintenanceDriver)?;
                        let trigger = trigger.ok_or(DaemonError::MaintenanceDriver)?;
                        let request = normal_driver_request(trigger)?;
                        mark_offline(&mut storage, &maintenance_lifecycle, operation_id)
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                        let dependencies = maintenance_driver_dependencies(
                            config,
                            config.environment(),
                            &prepared.startup_inputs,
                            &prepared.digest_keys,
                            &prepared.identifiers,
                            &prepared.clocks,
                            recovery,
                            retained_target_history_incarnation,
                            retained_metrics,
                        )?;
                        run_offline_maintenance(
                            &mut storage,
                            &maintenance_lifecycle,
                            &dependencies,
                            request,
                        )
                        .map_err(|_| DaemonError::MaintenanceDriver)?
                        .into_parts()
                        .1
                    }
                };
                Ok((prepared, startup))
            })();
        let (prepared, startup) = match driver_step {
            Ok(pair) => pair,
            Err(source) => {
                if let Some(mut hosted) = retained_hosted_mcp.take() {
                    let _ = hosted.drain_after_signal().await;
                }
                return Err(source);
            }
        };
        generation = start_generation_with_hosted_mcp(
            config,
            listener_config.clone(),
            started_at,
            startup,
            prepared,
            Arc::clone(&maintenance_lifecycle),
            maintenance.clone(),
            retained_hosted_mcp.take(),
        )
        .await?;
        if process_signal
            .take_pending()
            .await
            .map_err(DaemonError::ShutdownSignal)?
        {
            generation.cutover_route.stop();
            shutdown_before_ready(
                generation.graph,
                &mut generation.transport,
                &mut generation.hosted_mcp,
                &mut generation.hosted_http,
            )
            .await?;
            return Ok(());
        }
        retained_hosted_mcp = generation.hosted_mcp.take();
        if let Some(operation_id) = migration_operation_id {
            maintenance_lifecycle
                .finish_migration_ready(operation_id)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
            maintenance
                .finish_migration(operation_id)
                .map_err(|()| DaemonError::MaintenanceDriver)?;
        } else {
            maintenance_lifecycle
                .finish_ready(offline_operation_id.ok_or(DaemonError::MaintenanceDriver)?)
                .map_err(|_| DaemonError::MaintenanceDriver)?;
        }
        if let Err(source) = publish_readiness(generation.transport.endpoint()) {
            generation.cutover_route.stop();
            shutdown_before_ready(
                generation.graph,
                &mut generation.transport,
                &mut retained_hosted_mcp,
                &mut generation.hosted_http,
            )
            .await?;
            return Err(source);
        }
    }
}

fn normal_driver_request(
    trigger: MaintenanceTrigger,
) -> Result<MaintenanceDriverRequest, DaemonError> {
    match trigger {
        MaintenanceTrigger::CreateBackup { request, .. } => Ok(
            MaintenanceDriverRequest::create_backup(request.operation_id()),
        ),
        MaintenanceTrigger::RestoreBackup {
            request,
            credential,
            ..
        } => Ok(MaintenanceDriverRequest::restore_backup(
            request.operation_id(),
            credential,
        )),
        MaintenanceTrigger::RestoreArchivedBackup {
            request,
            credential,
            ..
        } => Ok(MaintenanceDriverRequest::restore_backup(
            request.operation_id(),
            credential,
        )),
        MaintenanceTrigger::RetireBackup { request, .. } => Ok(
            MaintenanceDriverRequest::retire_backup(request.operation_id()),
        ),
        MaintenanceTrigger::StorageScrub { request, .. } => Ok(
            MaintenanceDriverRequest::storage_scrub(request.operation_id()),
        ),
        MaintenanceTrigger::RecoveryRestore { .. }
        | MaintenanceTrigger::ContractMigrationApply { .. }
        | MaintenanceTrigger::OnlineContractMigrationApply { .. } => {
            Err(DaemonError::MaintenanceDriver)
        }
    }
}

fn trusted_audiences(config: &ServerConfig) -> Result<TrustedAudienceCatalog, DaemonError> {
    let mut audiences = vec![config.audience().clone()];
    audiences.extend(config.mcp_audience().cloned());
    TrustedAudienceCatalog::new(audiences).map_err(|_| DaemonError::MaintenanceDriver)
}

#[allow(clippy::too_many_arguments)]
fn maintenance_driver_dependencies<'a>(
    config: &ServerConfig,
    environment: &riffdb_types::Environment,
    startup_inputs: &StartupValidationInputs,
    digest_keys: &ProductionDigestKeys,
    identifiers: &ProductionIdentifierSources,
    clocks: &'a ProductionWallClocks,
    recovery: &'a MaintenanceRecoveryController,
    retained_target_history_incarnation: Option<u64>,
    metrics: Option<riffdb_observability::MetricRegistry>,
) -> Result<MaintenanceDriverDependencies<'a>, DaemonError> {
    Ok(MaintenanceDriverDependencies::new(
        startup_inputs.clone(),
        identifiers.database_ids(),
        config.redb_commit_profile(),
        digest_keys.shared_capability(),
        environment.clone(),
        config.audience().clone(),
        trusted_audiences(config)?,
        clocks,
        Arc::new(NoopAuthenticationTelemetry),
        Arc::new(NoopAuthorizationTelemetry),
        recovery,
        retained_target_history_incarnation,
        metrics,
    )
    .with_archives(
        config
            .archive_bindings()
            .map_err(|_| DaemonError::MaintenanceDriver)?,
    ))
}

fn startup_failure_allows_recovery(error: &RedbStartupError) -> bool {
    match error {
        RedbStartupError::Format(_) => false,
        RedbStartupError::Storage(error) => matches!(
            error.kind(),
            StorageErrorKind::CorruptData | StorageErrorKind::IncompatibleFormat
        ),
        RedbStartupError::Catalog(error) => error.storage_kind().is_some_and(|kind| {
            matches!(
                kind,
                StorageErrorKind::CorruptData | StorageErrorKind::IncompatibleFormat
            )
        }),
        RedbStartupError::Integrity(_) => true,
        RedbStartupError::Identifier(_) => false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_restore_retry_until_ready(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    startup: crate::startup::CheckedRedbStartup,
    receipt: ResumableMaintenanceReceipt,
    mut transport: HostedGrpc,
    lifecycle: Arc<ProductionLifecycleRoute>,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    maintenance: MaintenanceController,
    maintenance_receiver: &mut tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
    process_signal: &mut ProductionShutdownSignal,
    digest_keys: &ProductionDigestKeys,
    clocks: &ProductionWallClocks,
    identifiers: &ProductionIdentifierSources,
    recovery: &MaintenanceRecoveryController,
) -> Result<(), DaemonError> {
    let operation_id = receipt.operation_id();
    let input_hash = receipt.input_hash();
    let listener_config = transport.rebind_config();
    let routing = lifecycle.runtime_routing();
    // The narrow retry host discards the validated startup, so the target's
    // durable fence must be captured before the handoff. Without it the restore
    // driver has no monotonicity evidence if the target becomes unreadable.
    let retained_target_history_incarnation =
        Some(startup.retained_metadata().history_incarnation());
    let retry_host = match RunningRestoreRetryHost::start(
        startup,
        operation_id,
        input_hash,
        digest_keys,
        config,
        config.environment(),
        clocks,
        maintenance.clone(),
        Arc::clone(&lifecycle),
        identifiers,
    ) {
        Ok(host) => host,
        Err(source) => {
            lifecycle.stop();
            transport.drain_after_signal().await?;
            drop(lifecycle);
            return Err(DaemonError::RestoreRetryHostStart(source));
        }
    };

    let trigger = tokio::select! {
        signal = process_signal.received() => RestoreRetryProcessTrigger::Signal(signal),
        _reason = routing.stopped() => RestoreRetryProcessTrigger::Runtime,
        completion = &mut transport.task => RestoreRetryProcessTrigger::Transport(completion),
        maintenance = maintenance_receiver.recv() => {
            RestoreRetryProcessTrigger::Maintenance(maintenance)
        },
    };

    let RestoreRetryProcessTrigger::Maintenance(Some(
        trigger @ (MaintenanceTrigger::RestoreBackup { .. }
        | MaintenanceTrigger::RestoreArchivedBackup { .. }),
    )) = trigger
    else {
        retry_host.begin_transport_shutdown();
        return match trigger {
            RestoreRetryProcessTrigger::Signal(signal) => {
                let transport_result = transport.drain_after_signal().await;
                let host_result = retry_host.shutdown().await;
                drop(lifecycle);
                transport_result?;
                host_result.map_err(DaemonError::RestoreRetryHostShutdown)?;
                signal.map_err(DaemonError::ShutdownSignal)
            }
            RestoreRetryProcessTrigger::Transport(completion) => {
                let transport_result = classify_transport_completion(&completion);
                let host_result = retry_host.shutdown().await;
                drop(lifecycle);
                transport_result?;
                host_result.map_err(DaemonError::RestoreRetryHostShutdown)?;
                Err(DaemonError::TransportEnded)
            }
            RestoreRetryProcessTrigger::Runtime
            | RestoreRetryProcessTrigger::Maintenance(None)
            | RestoreRetryProcessTrigger::Maintenance(Some(_)) => {
                let transport_result = transport.drain_after_signal().await;
                let host_result = retry_host.shutdown().await;
                drop(lifecycle);
                transport_result?;
                host_result.map_err(DaemonError::RestoreRetryHostShutdown)?;
                Err(DaemonError::RuntimeStopped)
            }
        };
    };

    if trigger.offline_operation_id() != Some(operation_id) {
        retry_host.begin_transport_shutdown();
        transport.drain_after_signal().await?;
        retry_host
            .shutdown()
            .await
            .map_err(DaemonError::RestoreRetryHostShutdown)?;
        drop(lifecycle);
        maintenance_lifecycle.fail_closed(operation_id);
        return Err(DaemonError::MaintenanceDriver);
    }

    retry_host.begin_transport_shutdown();
    transport.drain_after_signal().await?;
    retry_host
        .shutdown()
        .await
        .map_err(DaemonError::RestoreRetryHostShutdown)?;
    drop(lifecycle);

    let prepared = GenerationInputs::load(config)?;
    let request = normal_driver_request(trigger)?;
    let driver_result = {
        let storage = maintenance.storage();
        let mut storage_slot = storage
            .write()
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        let mut storage = storage_slot
            .ordinary_mut()
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        mark_offline(&mut storage, &maintenance_lifecycle, operation_id)
            .map_err(|_| DaemonError::MaintenanceDriver)?;
        let dependencies = maintenance_driver_dependencies(
            config,
            config.environment(),
            &prepared.startup_inputs,
            &prepared.digest_keys,
            &prepared.identifiers,
            &prepared.clocks,
            recovery,
            retained_target_history_incarnation,
            None,
        )?;
        run_offline_maintenance(&mut storage, &maintenance_lifecycle, &dependencies, request)
            .map_err(|_| DaemonError::MaintenanceDriver)?
    };
    let (_terminal_receipt, startup) = driver_result.into_parts();
    let mut generation = start_generation(
        config,
        listener_config,
        started_at,
        startup,
        prepared,
        Arc::clone(&maintenance_lifecycle),
        maintenance.clone(),
    )
    .await?;
    if process_signal
        .take_pending()
        .await
        .map_err(DaemonError::ShutdownSignal)?
    {
        generation.cutover_route.stop();
        shutdown_before_ready(
            generation.graph,
            &mut generation.transport,
            &mut generation.hosted_mcp,
            &mut generation.hosted_http,
        )
        .await?;
        return Ok(());
    }
    maintenance_lifecycle
        .finish_ready(operation_id)
        .map_err(|_| DaemonError::MaintenanceDriver)?;
    run_ready_generations(
        config,
        started_at,
        generation,
        true,
        maintenance_lifecycle,
        maintenance,
        maintenance_receiver,
        process_signal,
        recovery,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_recovery_until_ready(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    mut transport: HostedGrpc,
    lifecycle: Arc<ProductionLifecycleRoute>,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    maintenance: MaintenanceController,
    maintenance_receiver: &mut tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
    process_signal: &mut ProductionShutdownSignal,
    host_identifiers: &ProductionIdentifierSources,
    recovery: &MaintenanceRecoveryController,
) -> Result<(), DaemonError> {
    let listener_config = transport.rebind_config();
    let routing = lifecycle.runtime_routing();
    let recovery_host = RunningRecoveryHost::start(
        maintenance.clone(),
        Arc::clone(&lifecycle),
        host_identifiers,
    )
    .map_err(DaemonError::RecoveryHostStart)?;

    loop {
        let trigger = tokio::select! {
            signal = process_signal.received() => RecoveryProcessTrigger::Signal(signal),
            _reason = routing.stopped() => RecoveryProcessTrigger::Runtime,
            completion = &mut transport.task => RecoveryProcessTrigger::Transport(completion),
            maintenance = maintenance_receiver.recv() => {
                RecoveryProcessTrigger::Maintenance(maintenance)
            },
        };
        let RecoveryProcessTrigger::Maintenance(Some(MaintenanceTrigger::RecoveryRestore {
            restore,
            completion,
        })) = trigger
        else {
            recovery_host.begin_transport_shutdown();
            return match trigger {
                RecoveryProcessTrigger::Signal(signal) => {
                    let transport_result = transport.drain_after_signal().await;
                    let host_result = recovery_host.shutdown().await;
                    transport_result?;
                    host_result.map_err(DaemonError::RecoveryHostShutdown)?;
                    signal.map_err(DaemonError::ShutdownSignal)
                }
                RecoveryProcessTrigger::Transport(completion) => {
                    let transport_result = classify_transport_completion(&completion);
                    let host_result = recovery_host.shutdown().await;
                    transport_result?;
                    host_result.map_err(DaemonError::RecoveryHostShutdown)?;
                    Err(DaemonError::TransportEnded)
                }
                RecoveryProcessTrigger::Runtime
                | RecoveryProcessTrigger::Maintenance(None)
                | RecoveryProcessTrigger::Maintenance(Some(_)) => {
                    let transport_result = transport.drain_after_signal().await;
                    let host_result = recovery_host.shutdown().await;
                    transport_result?;
                    host_result.map_err(DaemonError::RecoveryHostShutdown)?;
                    Err(DaemonError::RuntimeStopped)
                }
            };
        };

        let operation_id = restore.request().operation_id();
        let prepared = match GenerationInputs::load(config) {
            Ok(prepared) => prepared,
            Err(_) => {
                if maintenance_lifecycle
                    .release_recovery_restore(operation_id)
                    .is_err()
                {
                    let _ =
                        completion.complete(Err(RecoveryOfflineMaintenancePortError::Integrity));
                    recovery_host.begin_transport_shutdown();
                    transport.drain_after_signal().await?;
                    recovery_host
                        .shutdown()
                        .await
                        .map_err(DaemonError::RecoveryHostShutdown)?;
                    return Err(DaemonError::MaintenanceDriver);
                }
                let _ = completion.complete(Err(RecoveryOfflineMaintenancePortError::Unavailable));
                continue;
            }
        };
        let (_request_id, request, credential) = restore.into_parts();
        let attempt = {
            let storage = maintenance.storage();
            match storage.write() {
                Err(poisoned) => {
                    drop(poisoned.into_inner());
                    maintenance_lifecycle.fail_closed(operation_id);
                    RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::Integrity)
                }
                Ok(mut storage_slot) => {
                    if storage_slot.ordinary_ref().is_err() {
                        drop(storage_slot);
                        maintenance_lifecycle.fail_closed(operation_id);
                        RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::Unavailable)
                    } else {
                        let mut storage = storage_slot
                            .ordinary_mut()
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                        match crate::maintenance_driver::recovery_request_matches(
                            &mut storage,
                            &request,
                        ) {
                            Ok(false) => {
                                if maintenance_lifecycle
                                    .release_recovery_restore(operation_id)
                                    .is_err()
                                {
                                    RecoveryAttempt::Stop(
                                        RecoveryOfflineMaintenancePortError::Integrity,
                                    )
                                } else {
                                    RecoveryAttempt::Retry(
                                        RecoveryOfflineMaintenancePortError::InputMismatch,
                                    )
                                }
                            }
                            Err(_) => {
                                maintenance_lifecycle.fail_closed(operation_id);
                                RecoveryAttempt::Stop(
                                    RecoveryOfflineMaintenancePortError::OutcomeUnknown,
                                )
                            }
                            Ok(_) => match maintenance_driver_dependencies(
                                config,
                                config.environment(),
                                &prepared.startup_inputs,
                                &prepared.digest_keys,
                                &prepared.identifiers,
                                &prepared.clocks,
                                recovery,
                                None,
                                None,
                            ) {
                                Ok(dependencies) => match run_recovery_restore(
                                    &mut storage,
                                    &maintenance_lifecycle,
                                    &dependencies,
                                    RecoveryMaintenanceDriverRequest::new(request, credential),
                                ) {
                                    Ok(success) => RecoveryAttempt::Succeeded(Box::new(success)),
                                    Err(failure) => classify_recovery_driver_failure(
                                        &maintenance_lifecycle,
                                        operation_id,
                                        failure,
                                    ),
                                },
                                Err(_) => {
                                    maintenance_lifecycle.fail_closed(operation_id);
                                    RecoveryAttempt::Stop(
                                        RecoveryOfflineMaintenancePortError::Integrity,
                                    )
                                }
                            },
                        }
                    }
                }
            }
        };

        match attempt {
            RecoveryAttempt::Retry(error) => {
                let _ = completion.complete(Err(error));
            }
            RecoveryAttempt::Refused(result) => {
                let _ = completion.complete(Ok(result));
            }
            RecoveryAttempt::Stop(error) => {
                let _ = completion.complete(Err(error));
                recovery_host.begin_transport_shutdown();
                transport.drain_after_signal().await?;
                recovery_host
                    .shutdown()
                    .await
                    .map_err(DaemonError::RecoveryHostShutdown)?;
                return Err(DaemonError::MaintenanceDriver);
            }
            RecoveryAttempt::Terminal(result) => {
                let _ = completion.complete(Ok(result));
                recovery_host.begin_transport_shutdown();
                transport.drain_after_signal().await?;
                recovery_host
                    .shutdown()
                    .await
                    .map_err(DaemonError::RecoveryHostShutdown)?;
                return Err(DaemonError::MaintenanceDriver);
            }
            RecoveryAttempt::Succeeded(success) => {
                let (receipt, startup) = (*success).into_parts();
                let result = terminal_restore_result(&receipt)?;
                let _ = completion.complete(Ok(result));
                recovery_host.begin_transport_shutdown();
                transport.drain_after_signal().await?;
                recovery_host
                    .shutdown()
                    .await
                    .map_err(DaemonError::RecoveryHostShutdown)?;
                drop(lifecycle);

                let generation = start_generation(
                    config,
                    listener_config.clone(),
                    started_at,
                    startup,
                    prepared,
                    Arc::clone(&maintenance_lifecycle),
                    maintenance.clone(),
                )
                .await?;
                maintenance_lifecycle
                    .finish_ready(operation_id)
                    .map_err(|_| DaemonError::MaintenanceDriver)?;
                return run_ready_generations(
                    config,
                    started_at,
                    generation,
                    true,
                    maintenance_lifecycle,
                    maintenance,
                    maintenance_receiver,
                    process_signal,
                    recovery,
                )
                .await;
            }
        }
    }
}

fn terminal_restore_result(
    receipt: &crate::maintenance_driver::MaintenanceTerminalReceipt,
) -> Result<riffdb_service::OfflineMaintenanceStartResult, DaemonError> {
    use crate::maintenance_driver::MaintenanceTerminalReceipt;
    match receipt {
        MaintenanceTerminalReceipt::V1(receipt) => {
            start_result(OfflineMaintenanceStartDisposition::Terminal, receipt)
        }
        MaintenanceTerminalReceipt::V3(receipt) => {
            crate::maintenance_adapter::archive_start_result(
                OfflineMaintenanceStartDisposition::Terminal,
                receipt,
            )
        }
        MaintenanceTerminalReceipt::V2(_) | MaintenanceTerminalReceipt::V4(_) => {
            return Err(DaemonError::MaintenanceDriver);
        }
    }
    .map_err(|_| DaemonError::MaintenanceDriver)
}

fn classify_recovery_driver_failure(
    lifecycle: &MaintenanceLifecycle,
    operation_id: riffdb_types::OfflineMaintenanceOperationId,
    failure: MaintenanceDriverFailure,
) -> RecoveryAttempt {
    if failure.operation_id() != operation_id {
        lifecycle.fail_closed(operation_id);
        return RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::Integrity);
    }
    // `ADR-0404` Amendment 2 decision 1: an authorized refusal of another
    // release's backup answers its durable terminal receipt, and recovery
    // stays open for another backup.
    if matches!(
        failure.failure(),
        OfflineMaintenanceReceiptFailureV1::UnsupportedFormat { .. }
    ) {
        let result = match (
            failure.terminal_receipt(),
            failure.archive_terminal_receipt(),
        ) {
            (Some(receipt), None) => {
                start_result(OfflineMaintenanceStartDisposition::Terminal, receipt).ok()
            }
            (None, Some(receipt)) => crate::maintenance_adapter::archive_start_result(
                OfflineMaintenanceStartDisposition::Terminal,
                receipt,
            )
            .ok(),
            _ => None,
        };
        return match result {
            Some(result) if lifecycle.release_recovery_restore(operation_id).is_ok() => {
                RecoveryAttempt::Refused(result)
            }
            // A refusal whose receipt is not durable is an uncertain outcome.
            _ => {
                lifecycle.fail_closed(operation_id);
                RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::OutcomeUnknown)
            }
        };
    }
    if let Some(receipt) = failure.terminal_receipt() {
        return match start_result(OfflineMaintenanceStartDisposition::Terminal, receipt) {
            Ok(result) => RecoveryAttempt::Terminal(result),
            Err(_) => RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::Integrity),
        };
    }
    if let Some(receipt) = failure.archive_terminal_receipt() {
        return match crate::maintenance_adapter::archive_start_result(
            OfflineMaintenanceStartDisposition::Terminal,
            receipt,
        ) {
            Ok(result) => RecoveryAttempt::Terminal(result),
            Err(_) => RecoveryAttempt::Stop(RecoveryOfflineMaintenancePortError::Integrity),
        };
    }
    let (error, may_retry) = match failure.failure() {
        OfflineMaintenanceReceiptFailureV1::StagedAuthorizationFailed => (
            RecoveryOfflineMaintenancePortError::AuthorizationDenied,
            true,
        ),
        // Answered above with its receipt.
        OfflineMaintenanceReceiptFailureV1::UnsupportedFormat { .. } => {
            (RecoveryOfflineMaintenancePortError::OutcomeUnknown, false)
        }
        OfflineMaintenanceReceiptFailureV1::ArtifactUnavailable
        | OfflineMaintenanceReceiptFailureV1::StorageUnavailable => {
            (RecoveryOfflineMaintenancePortError::Unavailable, true)
        }
        OfflineMaintenanceReceiptFailureV1::ArtifactInvalid
        | OfflineMaintenanceReceiptFailureV1::ValidationFailed => {
            (RecoveryOfflineMaintenancePortError::Integrity, true)
        }
        OfflineMaintenanceReceiptFailureV1::ReceiptUnavailable => {
            (RecoveryOfflineMaintenancePortError::OutcomeUnknown, false)
        }
        OfflineMaintenanceReceiptFailureV1::QuiescenceFailed
        | OfflineMaintenanceReceiptFailureV1::InternalFailure => {
            (RecoveryOfflineMaintenancePortError::Integrity, false)
        }
    };
    if may_retry && lifecycle.release_recovery_restore(operation_id).is_ok() {
        RecoveryAttempt::Retry(error)
    } else {
        lifecycle.fail_closed(operation_id);
        RecoveryAttempt::Stop(error)
    }
}

#[allow(clippy::too_many_arguments)]
async fn start_generation(
    config: &ServerConfig,
    listener_config: ApplicationListenerConfig,
    started_at: riffdb_types::Timestamp,
    startup: crate::startup::CheckedRedbStartup,
    inputs: GenerationInputs,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    maintenance: MaintenanceController,
) -> Result<ReadyGeneration, DaemonError> {
    start_generation_with_hosted_mcp(
        config,
        listener_config,
        started_at,
        startup,
        inputs,
        maintenance_lifecycle,
        maintenance,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn start_generation_with_hosted_mcp(
    config: &ServerConfig,
    listener_config: ApplicationListenerConfig,
    started_at: riffdb_types::Timestamp,
    startup: crate::startup::CheckedRedbStartup,
    inputs: GenerationInputs,
    maintenance_lifecycle: Arc<MaintenanceLifecycle>,
    maintenance: MaintenanceController,
    mut existing_hosted_mcp: Option<HostedMcp>,
) -> Result<ReadyGeneration, DaemonError> {
    let GenerationInputs {
        digest_keys,
        startup_inputs: _,
        identifiers,
        clocks,
    } = inputs;
    let build = match build_info(&startup) {
        Ok(build) => build,
        Err(source) => {
            if let Some(mut hosted) = existing_hosted_mcp.take() {
                let _ = hosted.drain_after_signal().await;
            }
            return Err(source);
        }
    };
    let (initializing, activator, issuer) = RiffDbService::begin_initialization();
    let routing = RuntimeRoutingState::new();
    let lifecycle = Arc::new(ProductionLifecycleRoute::new_with_maintenance(
        initializing,
        issuer,
        routing.clone(),
        maintenance_lifecycle,
    ));
    let cutover_route =
        crate::cutover_hold_gate::CutoverHoldRoute::new_initializing(lifecycle.clone());
    crate::control_plane_host::hold_cutover_route(&cutover_route);
    let lifecycle_for_grpc: Arc<dyn GrpcLifecycleRoute> = cutover_route.clone();
    let limits = match GrpcRequestLimits::new(REQUEST_DURATION_LIMIT) {
        Ok(limits) => limits,
        Err(_) => {
            cutover_route.stop();
            if let Some(mut hosted) = existing_hosted_mcp.take() {
                let _ = hosted.drain_after_signal().await;
            }
            return Err(DaemonError::GrpcConfiguration);
        }
    };
    let routes =
        match GrpcDatabaseRoutes::new([(DatabaseAlias::default_alias(), lifecycle_for_grpc)]) {
            Ok(routes) => Arc::new(routes),
            Err(_) => {
                cutover_route.stop();
                if let Some(mut hosted) = existing_hosted_mcp.take() {
                    let _ = hosted.drain_after_signal().await;
                }
                return Err(DaemonError::GrpcConfiguration);
            }
        };
    crate::control_plane_host::serve_on(&routes);
    let application = GrpcApplication::with_database_routes_and_audience(
        routes,
        limits,
        config.audience().clone(),
    );
    let mut transport = match HostedGrpc::bind(listener_config, &application) {
        Ok(transport) => transport,
        Err(source) => {
            cutover_route.stop();
            if let Some(mut hosted) = existing_hosted_mcp.take() {
                let _ = hosted.drain_after_signal().await;
            }
            return Err(source);
        }
    };
    let (demotion, demotion_receiver) = crate::demotion_admission::DemotionController::channel();
    let graph = match ProductionGraphBuilder::new(
        startup,
        activator,
        digest_keys,
        config,
        &config.databases()[0],
        started_at,
        build,
        identifiers,
        clocks,
        lifecycle.clone(),
        maintenance,
    )
    .with_demotion(Some(demotion.clone()))
    .build()
    {
        Ok(graph) => graph,
        Err(source) => {
            cutover_route.stop();
            lifecycle.stop();
            transport.drain_after_signal().await?;
            if let Some(mut hosted) = existing_hosted_mcp.take() {
                let _ = hosted.drain_after_signal().await;
            }
            return Err(DaemonError::GraphBuild(source));
        }
    };
    cutover_route.install_active(graph.active_generation_routes());
    let mut hosted_mcp = match config.mcp_listener() {
        Some(mcp_listener) => {
            let Some(dependencies) = graph.hosted_mcp_dependencies() else {
                cutover_route.stop();
                let mut no_hosted_http = None;
                shutdown_before_ready(
                    graph,
                    &mut transport,
                    &mut existing_hosted_mcp,
                    &mut no_hosted_http,
                )
                .await?;
                return Err(DaemonError::McpDependencies);
            };
            let dependencies = cutover_route.wrap_hosted_mcp_dependencies(dependencies);
            if let Some(existing) = existing_hosted_mcp.take() {
                match existing.replace(&DatabaseAlias::default_alias(), dependencies) {
                    Ok(()) => Some(existing),
                    Err(source) => {
                        cutover_route.stop();
                        let mut failed_mcp = Some(existing);
                        let mut no_hosted_http = None;
                        shutdown_before_ready(
                            graph,
                            &mut transport,
                            &mut failed_mcp,
                            &mut no_hosted_http,
                        )
                        .await?;
                        return Err(DaemonError::McpStart(source));
                    }
                }
            } else {
                match HostedMcp::bind_listener(mcp_listener, config.mcp_origins(), dependencies)
                    .await
                {
                    Ok(hosted) => Some(hosted),
                    Err(source) => {
                        cutover_route.stop();
                        let mut no_hosted_mcp = None;
                        let mut no_hosted_http = None;
                        shutdown_before_ready(
                            graph,
                            &mut transport,
                            &mut no_hosted_mcp,
                            &mut no_hosted_http,
                        )
                        .await?;
                        return Err(DaemonError::McpStart(source));
                    }
                }
            }
        }
        None => {
            if let Some(mut hosted) = existing_hosted_mcp.take() {
                let _ = hosted.drain_after_signal().await;
            }
            None
        }
    };
    let mut hosted_http = match config.http_listener() {
        Some(http_listener) => {
            let dependencies =
                cutover_route.wrap_hosted_http_dependencies(graph.hosted_http_dependencies());
            match HostedHttp::bind_listener(http_listener, dependencies).await {
                Ok(hosted) => Some(hosted),
                Err(source) => {
                    cutover_route.stop();
                    let mut no_hosted_http = None;
                    shutdown_before_ready(
                        graph,
                        &mut transport,
                        &mut hosted_mcp,
                        &mut no_hosted_http,
                    )
                    .await?;
                    return Err(DaemonError::HttpStart(source));
                }
            }
        }
        None => None,
    };
    if transport.is_finished()
        || hosted_mcp.as_ref().is_some_and(HostedMcp::is_finished)
        || hosted_http.as_ref().is_some_and(HostedHttp::is_finished)
    {
        let grpc_finished = transport.is_finished();
        let mcp_finished = hosted_mcp.as_ref().is_some_and(HostedMcp::is_finished);
        let http_finished = hosted_http.as_ref().is_some_and(HostedHttp::is_finished);
        if let Some(hosted_mcp) = hosted_mcp.as_mut() {
            hosted_mcp.begin_shutdown();
        }
        if let Some(hosted_http) = hosted_http.as_mut() {
            hosted_http.begin_shutdown();
        }
        let notification_stop_failed = graph.begin_transport_shutdown().is_err();
        let transport_result = if grpc_finished {
            transport.completed().await
        } else {
            transport.drain_after_signal().await
        };
        let mcp_result = match hosted_mcp.as_mut() {
            Some(hosted_mcp) if mcp_finished => hosted_mcp.completed().await,
            Some(hosted_mcp) => hosted_mcp.drain_after_signal().await,
            None => Ok(()),
        };
        let http_result = match hosted_http.as_mut() {
            Some(hosted_http) if http_finished => hosted_http.completed().await,
            Some(hosted_http) => hosted_http.drain_after_signal().await,
            None => Ok(()),
        };
        cutover_route.stop();
        let graph_result = graph.shutdown().await;
        if notification_stop_failed {
            return Err(DaemonError::NotificationShutdown);
        }
        graph_result.map_err(DaemonError::GraphShutdown)?;
        transport_result?;
        mcp_result.map_err(DaemonError::McpStop)?;
        http_result.map_err(DaemonError::HttpStop)?;
        return Err(if grpc_finished {
            DaemonError::TransportEnded
        } else if mcp_finished {
            DaemonError::McpTransportEnded
        } else {
            DaemonError::HttpTransportEnded
        });
    }
    drop(lifecycle);
    Ok(ReadyGeneration {
        graph,
        routing,
        cutover_route,
        transport,
        hosted_mcp,
        hosted_http,
        demotion: Some(demotion),
        demotion_receiver: Some(demotion_receiver),
    })
}

async fn shutdown_before_ready(
    graph: RunningProductionGraph,
    transport: &mut HostedGrpc,
    hosted_mcp: &mut Option<HostedMcp>,
    hosted_http: &mut Option<HostedHttp>,
) -> Result<(), DaemonError> {
    if let Some(hosted_mcp) = hosted_mcp.as_mut() {
        hosted_mcp.begin_shutdown();
    }
    if let Some(hosted_http) = hosted_http.as_mut() {
        hosted_http.begin_shutdown();
    }
    let notification_stop_failed = graph.begin_transport_shutdown().is_err();
    let transport_result = transport.drain_after_signal().await;
    let mcp_result = match hosted_mcp.as_mut() {
        Some(hosted_mcp) => hosted_mcp.drain_after_signal().await,
        None => Ok(()),
    };
    let http_result = match hosted_http.as_mut() {
        Some(hosted_http) => hosted_http.drain_after_signal().await,
        None => Ok(()),
    };
    transport_result?;
    mcp_result.map_err(DaemonError::McpStop)?;
    http_result.map_err(DaemonError::HttpStop)?;
    graph.shutdown().await.map_err(DaemonError::GraphShutdown)?;
    if notification_stop_failed {
        Err(DaemonError::NotificationShutdown)
    } else {
        Ok(())
    }
}

fn load_production_digest_keys(config: &ServerConfig) -> Result<ProductionDigestKeys, DaemonError> {
    load_digest_key_providers(
        None,
        Some(config.capability_key_path()),
        None,
        Some(config.idempotency_key_path()),
    )
    .map(ProductionDigestKeys::new)
    .map_err(|_| DaemonError::DigestKeys)
}

fn startup_validation_inputs(
    digest_keys: &ProductionDigestKeys,
    authorization_time: riffdb_types::Timestamp,
) -> Result<StartupValidationInputs, DaemonError> {
    let capability = ReadableCapabilityDigestInventory::new(
        digest_keys
            .capability()
            .readable_key_ids()
            .map(ReadableDigestKey::v1)
            .collect(),
    )
    .map_err(DaemonError::StartupInventory)?;
    let idempotency = ReadableIdempotencyDigestInventory::new(
        digest_keys
            .idempotency()
            .readable_key_ids()
            .map(ReadableDigestKey::v1)
            .collect(),
    )
    .map_err(DaemonError::StartupInventory)?;
    Ok(StartupValidationInputs::new(
        authorization_time,
        capability,
        idempotency,
    ))
}

pub(crate) fn build_info(
    startup: &crate::startup::CheckedRedbStartup,
) -> Result<BuildInfo, DaemonError> {
    build_info_for_format(startup.retained_metadata().storage_format_version().get())
}
fn build_info_for_format(format_version: u32) -> Result<BuildInfo, DaemonError> {
    // Release packaging supplies RIFFDB_GIT_REVISION; the fallback is truthful for local builds.
    BuildInfo::new(
        env!("CARGO_PKG_VERSION"),
        option_env!("RIFFDB_GIT_REVISION").unwrap_or("development-unversioned"),
        "rustc-1.97.0",
        Vec::new(),
        format_version,
        EXECUTABLE_IR_VERSION_V1,
        MCP_PROTOCOL_VERSION,
    )
    .map_err(|_| DaemonError::BuildInfo)
}

#[allow(clippy::too_many_arguments)]
async fn supervise_ready_process(
    config: &ServerConfig,
    started_at: riffdb_types::Timestamp,
    mut graph: RunningProductionGraph,
    mut routing: RuntimeRoutingState,
    cutover_route: &Arc<crate::cutover_hold_gate::CutoverHoldRoute>,
    mut transport: HostedGrpc,
    hosted_mcp: &mut Option<HostedMcp>,
    mut hosted_http: Option<HostedHttp>,
    shutdown: &mut Option<ShutdownReceiver>,
    stdin_thread: &mut Option<JoinHandle<()>>,
    process_signal: &mut ProductionShutdownSignal,
    maintenance_lifecycle: &Arc<MaintenanceLifecycle>,
    maintenance: &MaintenanceController,
    maintenance_receiver: &mut tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
    demotion_controller: Option<Arc<crate::demotion_admission::DemotionController>>,
    demotion_receiver: &mut Option<
        tokio::sync::mpsc::Receiver<crate::demotion_admission::DemotionTrigger>,
    >,
    recovery: &MaintenanceRecoveryController,
) -> Result<ReadyProcessCompletion, DaemonError> {
    let online_migration::ReconciledOnlineMigration {
        worker: mut online_migration_worker,
        mut activating_completion,
    } = if maintenance_lifecycle.online_execution_enabled() {
        online_migration::reconcile_and_spawn_online_migration_if_active(
            config,
            &graph,
            maintenance,
        )?
    } else {
        online_migration::ReconciledOnlineMigration::default()
    };
    // Live diagnostic copies survive a later harness/daemon failure. They do
    // not run on the writer, change checkpoint selection, or replace the final
    // shutdown census. Preserve the same observer settings in compared arms.
    enum OnlineMaintenanceBackgroundOutcome {
        Completed,
        ScrubFailed,
        RestoreReady(Box<PreparedOnlineRestore>),
    }
    let mut online_maintenance_task: Option<
        tokio::task::JoinHandle<Result<OnlineMaintenanceBackgroundOutcome, DaemonError>>,
    > = None;
    let mut checkpoint_progress = checkpoint_progress::CheckpointProgress::new(
        std::env::var_os("RIFFDB_WRITER_BATCH_DIAGNOSTICS").is_some_and(|value| value == "1"),
    );
    let mut trigger = loop {
        let selected = tokio::select! {
            line = checkpoint_progress.next_line(riffdb_storage_redb::writer_checkpoint_census_v1),
                if checkpoint_progress.enabled() => {
                let _ = writeln!(std::io::stderr().lock(), "{line}");
                None
            },
            command = wait_for_shutdown_input(shutdown) => command,
            signal = process_signal.received() => Some(ReadyProcessTrigger::Signal(signal)),
            reason = routing.stopped() => Some(ReadyProcessTrigger::Runtime(reason)),
            completion = &mut transport.task => Some(ReadyProcessTrigger::Transport(completion)),
            completion = wait_for_hosted_mcp(hosted_mcp) => {
                Some(ReadyProcessTrigger::McpTransport(completion))
            },
            completion = wait_for_hosted_http(&mut hosted_http) => {
                Some(ReadyProcessTrigger::HttpTransport(completion))
            },
            maintenance_outcome = async {
                match online_maintenance_task.as_mut() {
                    Some(handle) => handle.await,
                    None => std::future::pending().await,
                }
            } => {
                online_maintenance_task = None;
                match maintenance_outcome {
                    Ok(Ok(OnlineMaintenanceBackgroundOutcome::Completed)) => None,
                    Ok(Ok(OnlineMaintenanceBackgroundOutcome::ScrubFailed)) => {
                        graph.record_online_scrub_failure();
                        None
                    }
                    Ok(Ok(OnlineMaintenanceBackgroundOutcome::RestoreReady(prepared))) => {
                        Some(ReadyProcessTrigger::OnlineRestoreCutover(prepared))
                    }
                    Ok(Err(_)) | Err(_) => Some(ReadyProcessTrigger::Runtime(
                        RuntimeStopReason::SupervisionStateCorrupted,
                    )),
                }
            },
            worker_outcome = wait_for_online_migration_worker(&mut online_migration_worker) => {
                online_migration_worker = None;
                let outcome = worker_outcome
                    .map_err(|_| DaemonError::MaintenanceDriver)?
                    .map_err(|()| DaemonError::MaintenanceDriver)?;
                match outcome {
                    crate::online_migration_driver::OnlineMigrationBackgroundOutcome::Paused => None,
                    crate::online_migration_driver::OnlineMigrationBackgroundOutcome::TerminalWithoutCutover {
                        operation_id,
                    } => {
                        let _ = maintenance.finish_migration(operation_id);
                        None
                    }
                    crate::online_migration_driver::OnlineMigrationBackgroundOutcome::ReadyForCutover(
                        prepared,
                    ) => {
                        (graph, routing, online_migration_worker) =
                            online_migration::execute_single_db_online_cutover(
                                config,
                                started_at,
                                graph,
                                routing,
                                cutover_route,
                                maintenance_lifecycle,
                                maintenance,
                                demotion_controller.clone(),
                                recovery,
                                *prepared,
                            )
                            .await?;
                        None
                    }
                }
            },
            trigger = maintenance_receiver.recv(), if online_maintenance_task.is_none() => {
                match trigger {
                    Some(mut trigger @ MaintenanceTrigger::OnlineContractMigrationApply { .. })
                        if maintenance_lifecycle.online_execution_enabled() =>
                    {
                        trigger
                            .wait_for_start_ready()
                            .await
                            .map_err(|()| DaemonError::MaintenanceDriver)?;
                        let operation_id = trigger
                            .online_migration_operation_id()
                            .ok_or(DaemonError::MaintenanceDriver)?;
                        if let Some(previous) = online_migration_worker.take() {
                            previous.cancel_and_join().await;
                        }
                        online_migration_worker = Some(
                            online_migration::spawn_online_migration_for_trigger(
                                config,
                                &graph,
                                maintenance,
                                operation_id,
                            )?,
                        );
                        None
                    }
                    Some(mut trigger @ MaintenanceTrigger::CreateBackup { .. })
                        if maintenance_lifecycle.online_execution_enabled() =>
                    {
                        trigger
                            .wait_for_start_ready()
                            .await
                            .map_err(|()| DaemonError::MaintenanceDriver)?;
                        let operation_id = trigger
                            .offline_operation_id()
                            .ok_or(DaemonError::MaintenanceDriver)?;
                        let shared_ports = graph.shared_read_ports();
                        let storage = maintenance.storage();
                        let lifecycle = Arc::clone(maintenance_lifecycle);
                        online_maintenance_task = Some(tokio::task::spawn_blocking(move || {
                            let mut storage_slot =
                                storage.write_for_online_task(operation_id).map_err(|_| DaemonError::MaintenanceDriver)?;
                            let mut storage = storage_slot
                                .ordinary_mut()
                                .map_err(|_| DaemonError::MaintenanceDriver)?;
                            run_online_create_backup(
                                &mut storage,
                                &shared_ports,
                                &lifecycle,
                                operation_id,
                            )
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                            Ok(OnlineMaintenanceBackgroundOutcome::Completed)
                        }));
                        None
                    }
                    Some(mut trigger @ MaintenanceTrigger::StorageScrub { .. })
                        if maintenance_lifecycle.online_execution_enabled() =>
                    {
                        trigger
                            .wait_for_start_ready()
                            .await
                            .map_err(|()| DaemonError::MaintenanceDriver)?;
                        let operation_id = trigger
                            .offline_operation_id()
                            .ok_or(DaemonError::MaintenanceDriver)?;
                        let prepared = GenerationInputs::load(config)?;
                        let startup_inputs = prepared.startup_inputs;
                        let shared_ports = graph.shared_read_ports();
                        let storage = maintenance.storage();
                        let lifecycle = Arc::clone(maintenance_lifecycle);
                        online_maintenance_task = Some(tokio::task::spawn_blocking(move || {
                            let mut storage_slot =
                                storage.write_for_online_task(operation_id).map_err(|_| DaemonError::MaintenanceDriver)?;
                            let mut storage = storage_slot
                                .ordinary_mut()
                                .map_err(|_| DaemonError::MaintenanceDriver)?;
                            let passed = run_online_storage_scrub(
                                &mut storage,
                                &shared_ports,
                                &lifecycle,
                                startup_inputs,
                                operation_id,
                            )
                            .map_err(|_| DaemonError::MaintenanceDriver)?;
                            Ok(if passed {
                                OnlineMaintenanceBackgroundOutcome::Completed
                            } else {
                                OnlineMaintenanceBackgroundOutcome::ScrubFailed
                            })
                        }));
                        None
                    }
                    Some(
                        mut trigger @ (MaintenanceTrigger::RestoreBackup { .. }
                        | MaintenanceTrigger::RestoreArchivedBackup { .. }),
                    ) if maintenance_lifecycle.online_execution_enabled() => {
                        trigger
                            .wait_for_start_ready()
                            .await
                            .map_err(|()| DaemonError::MaintenanceDriver)?;
                        let operation_id = trigger
                            .offline_operation_id()
                            .ok_or(DaemonError::MaintenanceDriver)?;
                        let MaintenanceDriverRequest::RestoreBackup { credential, .. } =
                            normal_driver_request(trigger)?
                        else {
                            return Err(DaemonError::MaintenanceDriver);
                        };
                        let prepared_inputs = GenerationInputs::load(config)?;
                        let config_clone = config.clone();
                        let environment = config.environment().clone();
                        let storage = maintenance.storage();
                        let lifecycle = Arc::clone(maintenance_lifecycle);
                        let retained_target_history_incarnation =
                            graph.retained_history_incarnation();
                        let retained_metrics = Some(graph.metrics());
                        online_maintenance_task = Some(tokio::task::spawn_blocking(move || {
                            let recovery = MaintenanceRecoveryController::disabled();
                            let mut storage_slot =
                                storage.write_for_online_task(operation_id).map_err(|_| DaemonError::MaintenanceDriver)?;
                            let mut storage = storage_slot
                                .ordinary_mut()
                                .map_err(|_| DaemonError::MaintenanceDriver)?;
                            let dependencies = maintenance_driver_dependencies(
                                &config_clone,
                                &environment,
                                &prepared_inputs.startup_inputs,
                                &prepared_inputs.digest_keys,
                                &prepared_inputs.identifiers,
                                &prepared_inputs.clocks,
                                &recovery,
                                retained_target_history_incarnation,
                                retained_metrics,
                            )?;
                            match prepare_online_restore_stage(
                                &mut storage,
                                &lifecycle,
                                &dependencies,
                                operation_id,
                                credential,
                            )
                            .map_err(|_| DaemonError::MaintenanceDriver)?
                            {
                                OnlineRestorePreparation::FailedReady => {
                                    Ok(OnlineMaintenanceBackgroundOutcome::Completed)
                                }
                                OnlineRestorePreparation::ReadyForCutover(prepared) => Ok(
                                    OnlineMaintenanceBackgroundOutcome::RestoreReady(prepared),
                                ),
                            }
                        }));
                        None
                    }
                    Some(trigger) => Some(ReadyProcessTrigger::Maintenance(trigger)),
                    None => Some(ReadyProcessTrigger::Runtime(
                        RuntimeStopReason::SupervisionStateCorrupted,
                    )),
                }
            },
            demotion_event = async {
                match demotion_receiver.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match demotion_event {
                    Some(trigger) => {
                        if demotion::is_complete_attachment(&trigger) {
                            Some(ReadyProcessTrigger::DemoteToFollower(Box::new(trigger)))
                        } else {
                            demotion::execute_prepare_handoff(
                                &config.databases()[0],
                                &graph,
                                Some(cutover_route),
                                trigger,
                            )
                            .await;
                            None
                        }
                    }
                    None => {
                        *demotion_receiver = None;
                        None
                    }
                }
            },
        };
        if let Some(trigger) = selected {
            break trigger;
        }
    };
    if let Some(task) = online_maintenance_task.take() {
        let _ = task.await;
    }
    if let Some(completion) = activating_completion.take() {
        completion.cancel_and_join().await;
    }
    if let Some(worker) = online_migration_worker.take() {
        worker.cancel_and_join().await;
    }
    if let ReadyProcessTrigger::DemoteToFollower(trigger) = trigger {
        return demotion::complete_single_db_demotion_and_supervise(
            config,
            started_at,
            graph,
            cutover_route,
            transport,
            hosted_mcp,
            hosted_http,
            shutdown,
            stdin_thread,
            process_signal,
            maintenance_lifecycle,
            maintenance,
            *trigger,
        )
        .await;
    }
    if let ReadyProcessTrigger::Maintenance(ref mut trigger) = trigger {
        trigger
            .wait_for_start_ready()
            .await
            .map_err(|()| DaemonError::MaintenanceDriver)?;
    }

    let maintenance_shutdown = matches!(
        trigger,
        ReadyProcessTrigger::Maintenance(_) | ReadyProcessTrigger::OnlineRestoreCutover(_)
    );
    let mut stopping_hosted_mcp = if maintenance_shutdown {
        if let Some(hosted_mcp) = hosted_mcp.as_ref() {
            hosted_mcp
                .suspend(&DatabaseAlias::default_alias())
                .map_err(DaemonError::McpStart)?;
        }
        None
    } else {
        let mut taken = hosted_mcp.take();
        if let Some(hosted_mcp) = taken.as_mut() {
            let _ = hosted_mcp.suspend(&DatabaseAlias::default_alias());
            hosted_mcp.begin_shutdown();
        }
        taken
    };
    if let Some(hosted_http) = hosted_http.as_mut() {
        hosted_http.begin_shutdown();
    }
    let write_completion_groups = graph.write_completion_group_snapshot();
    let dispatch_reasons = graph.command_group_dispatch_snapshot();
    // ADR-0182: the background scrub's closed terminal observation at
    // shutdown, recorded into the release census line (which the evidence
    // harness already captures and parses) so a bounded stderr ring cannot
    // evict it.
    let scrub_observation = graph.scrub_observation();
    crate::shutdown_census::record_background_scrub(
        scrub_observation.state,
        scrub_observation.rows_walked,
        scrub_observation.total_us.unwrap_or(0),
        scrub_observation.rows_per_second.unwrap_or(0),
    );
    crate::shutdown_census::record_online_retention(graph.retention_observation());
    let read_stages = graph.read_stage_snapshot();
    let write_service_stages = graph.write_service_stage_snapshot();
    let command_stages = graph.command_stage_snapshot();
    let writer_evidence = graph.writer_evidence_snapshot();
    let completion_lane_evidence = graph.completion_lane_evidence_snapshot();
    let writer_frame_census = riffdb_storage_redb::writer_command_frame_census_v1();
    let writer_flush_census = riffdb_storage_redb::writer_command_flush_census_v1();
    let writer_journal_stage_census = riffdb_storage_redb::writer_journal_stage_census_v1();
    let writer_publication_stage_census = riffdb_storage_redb::writer_publication_stage_census_v2();
    let writer_checkpoint_census = riffdb_storage_redb::writer_checkpoint_census_v1();
    let writer_overlay_census = riffdb_storage_redb::writer_overlay_census_v1();
    let query_execute_census = riffdb_storage_redb::query_execute_census_v1();
    let writer_batch_census = riffdb_commit::writer_batch_stage_census_v1();
    let notification_stop_failed = graph.begin_transport_shutdown().is_err();
    let transport_result = match &trigger {
        ReadyProcessTrigger::Transport(completion) => classify_transport_completion(completion),
        ReadyProcessTrigger::Command
        | ReadyProcessTrigger::ShutdownInputFailure
        | ReadyProcessTrigger::Signal(_)
        | ReadyProcessTrigger::Runtime(_)
        | ReadyProcessTrigger::McpTransport(_)
        | ReadyProcessTrigger::HttpTransport(_)
        | ReadyProcessTrigger::Maintenance(_)
        | ReadyProcessTrigger::OnlineRestoreCutover(_)
        | ReadyProcessTrigger::DemoteToFollower(_) => transport.drain_after_signal().await,
    };
    let mcp_result = match (&trigger, stopping_hosted_mcp.as_mut()) {
        (ReadyProcessTrigger::McpTransport(completion), _) => *completion,
        (_, Some(stopping)) => stopping.drain_after_signal().await,
        (_, None) => Ok(()),
    };
    drop(stopping_hosted_mcp);
    let http_result = match (&trigger, hosted_http.as_mut()) {
        (ReadyProcessTrigger::HttpTransport(completion), Some(_)) => *completion,
        (_, Some(hosted_http)) => hosted_http.drain_after_signal().await,
        (_, None) => Ok(()),
    };
    if !transport_is_terminal(&transport_result)
        || !mcp_transport_is_terminal(&mcp_result)
        || !http_transport_is_terminal(&http_result)
    {
        if !transport_is_terminal(&transport_result) {
            return transport_result.map(|()| ReadyProcessCompletion::Stopped);
        }
        if !mcp_transport_is_terminal(&mcp_result) {
            return Err(DaemonError::McpStop(
                mcp_result.expect_err("a nonterminal MCP result is an error"),
            ));
        }
        return Err(DaemonError::HttpStop(
            http_result.expect_err("a nonterminal HTTP result is an error"),
        ));
    }
    cutover_route.stop();
    let graph_result = if maintenance_shutdown {
        tokio::time::sleep(Duration::from_millis(25)).await;
        graph
            .shutdown_for_maintenance_with_stage_evidence(recovery)
            .await
    } else {
        graph.shutdown_with_stage_evidence().await
    };
    if let Err(error) = &graph_result
        && error.checkpoint_close_receipt().is_some()
    {
        emit_diagnostic(Diagnostic::GraphStageLabels);
        emit_diagnostic(Diagnostic::FailedCheckpoint(error));
    }
    if let Ok(shutdown_stages) = &graph_result {
        let counts = write_completion_groups
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let reasons = dispatch_reasons
            .0
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let stdout = io::stdout();
        let mut stdout = stdout.lock();
        // BYTE-IDENTICAL with prior releases: Tier 2 harness depends on this line.
        let _ = writeln!(stdout, "riffdb-write-completion-groups-v1\t{counts}");
        let _ = writeln!(stdout, "riffdb-dispatch-reasons-v1\t{reasons}");
        let _ = writeln!(stdout, "{}", shutdown_stages.format_v1_line());
        // Stderr for both: the shutdown evidence block on stdout is an exact
        // ordered protocol, and an additional line in it fails a lifecycle
        // transition. Stamp the receipt moment so the remainder to the process
        // boundary is attributable too.
        emit_diagnostic(Diagnostic::GraphStageLabels);
        emit_diagnostic(Diagnostic::Checkpoint(*shutdown_stages));
        emit_diagnostic(Diagnostic::Shutdown);
        emit_diagnostic(Diagnostic::Extents);
        emit_diagnostic(Diagnostic::JournalSpares(
            riffdb_storage_redb::writer_spare_census_v1(),
        ));
        emit_diagnostic(Diagnostic::Receipts);
        emit_diagnostic(Diagnostic::SourceValidation);
        emit_diagnostic(Diagnostic::SourceAdmission);
        emit_diagnostic(Diagnostic::SourceTurn);
        emit_diagnostic(Diagnostic::SourceReclamation);
        emit_diagnostic(Diagnostic::DurableFlushGroups);
        emit_diagnostic(Diagnostic::LocatorCache(
            riffdb_storage_redb::command_locator_cache_census_v1(),
        ));
        crate::shutdown_census::mark_graph_receipt();
        let read_stages_line = riffdb_observability::format_read_stages_v1_line(&read_stages);
        let _ = writeln!(stdout, "{read_stages_line}");
        let write_service_stages_line =
            riffdb_observability::format_write_service_stages_v1_line(&write_service_stages);
        let _ = writeln!(stdout, "{write_service_stages_line}");
        let command_stages_line =
            riffdb_observability::format_command_stages_v1_line(&command_stages);
        let _ = writeln!(stdout, "{command_stages_line}");
        let writer_evidence_line =
            riffdb_observability::format_writer_evidence_v1_line(&writer_evidence);
        let _ = writeln!(stdout, "{writer_evidence_line}");
        let completion_lane_evidence_line =
            riffdb_observability::format_completion_lane_evidence_v1_line(
                &completion_lane_evidence,
            );
        let _ = writeln!(stdout, "{completion_lane_evidence_line}");
        let writer_frame_census = writer_frame_census
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let _ = writeln!(
            stdout,
            "riffdb-writer-frame-census-v1\t{writer_frame_census}"
        );
        let writer_flush_census = writer_flush_census
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let _ = writeln!(
            stdout,
            "riffdb-writer-flush-census-v1\t{writer_flush_census}"
        );
        let writer_journal_stage_census = writer_journal_stage_census
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let _ = writeln!(
            stdout,
            "riffdb-writer-journal-stages-v1\t{writer_journal_stage_census}"
        );
        let writer_publication_stage_census = writer_publication_stage_census
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let _ = writeln!(
            stdout,
            "riffdb-writer-publication-stages-v2\t{writer_publication_stage_census}"
        );
        let writer_checkpoint_census = writer_checkpoint_census
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let _ = writeln!(
            stdout,
            "riffdb-writer-checkpoint-census-v1\t{writer_checkpoint_census}"
        );
        let _ = writeln!(
            stdout,
            "riffdb-writer-overlay-census-v1\tpeak_charged_bytes={writer_overlay_census}"
        );
        // Diagnostic-only, and zero unless RIFFDB_COMMAND_SERVICE_DIAGNOSTICS=1
        // populated it. The writer censuses start where the writer picks a
        // command up; this one covers the service path around it.
        let command_service_stage_census = riffdb_service::command_service_stage_census_v1();
        if command_service_stage_census[riffdb_service::COMMAND_SERVICE_STAGE_LABELS_V1.len()] > 0 {
            let labels = riffdb_service::COMMAND_SERVICE_STAGE_LABELS_V1.join(",");
            let values = command_service_stage_census
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let _ = writeln!(
                stdout,
                "riffdb-command-service-stages-v1\tlabels={labels}\tvalues={values}"
            );
        }
        if query_execute_census.total_count > 0 {
            let stage_names = riffdb_storage_redb::QUERY_EXECUTE_STAGE_LABELS_V1.join(",");
            let windows = query_execute_census
                .windows
                .iter()
                .map(|window| {
                    let mut values = Vec::with_capacity(
                        riffdb_storage_redb::QUERY_EXECUTE_STAGE_LABELS_V1.len()
                            + riffdb_storage_redb::QUERY_EXECUTE_TRAILING_VALUES_V1
                            + 1,
                    );
                    values.push(window.count.to_string());
                    values.extend(window.stage_ns.iter().map(u64::to_string));
                    values.push(window.overlay_transitions_sum.to_string());
                    values.push(window.overlay_transitions_max.to_string());
                    values.push(window.overlay_bytes_sum.to_string());
                    values.push(window.overlay_bytes_max.to_string());
                    values.push(window.authority_tail_bytes_sum.to_string());
                    values.push(window.authority_tail_bytes_max.to_string());
                    values.push(window.authority_tail_commands_sum.to_string());
                    values.push(window.authority_tail_commands_max.to_string());
                    values.push(window.entity_point_reads_sum.to_string());
                    values.push(window.entity_point_reads_max.to_string());
                    values.push(window.index_rows_sum.to_string());
                    values.push(window.index_rows_max.to_string());
                    values.push(window.index_range_reads_sum.to_string());
                    values.push(window.index_range_reads_max.to_string());
                    values.push(window.program_steps_sum.to_string());
                    values.push(window.program_steps_max.to_string());
                    values.join(",")
                })
                .collect::<Vec<_>>()
                .join(";");
            let _ = writeln!(
                stdout,
                "riffdb-query-execute-windows-v1\t{}\t{}\t{stage_names}\t{}\t{windows}",
                riffdb_storage_redb::QUERY_EXECUTE_WINDOW_WIDTH_V1,
                riffdb_storage_redb::QUERY_EXECUTE_WINDOW_COUNT_V1,
                query_execute_census.total_count,
            );
        }
        // A debug build inflates CPU and leaves I/O alone, so it does not scale
        // a stage census uniformly -- it reorders it. Measuring one and reading
        // the ordering as real produced a complete, confidently wrong write-path
        // decomposition once; say so where the numbers are handed over. Stderr,
        // because the stdout evidence block is an exact ordered protocol.
        if cfg!(debug_assertions)
            && (writer_batch_census.total_count > 0 || query_execute_census.total_count > 0)
        {
            emit_diagnostic(Diagnostic::DebugProfile);
        }
        // Diagnostic-only, and absent unless RIFFDB_WRITER_BATCH_DIAGNOSTICS=1
        // populated it, so the ordered evidence block is unchanged by default.
        if writer_batch_census.total_count > 0 {
            let _ = writeln!(
                stdout,
                "{}",
                riffdb_commit::format_writer_batch_stages_v1_line(&writer_batch_census)
            );
        }
        let _ = stdout.flush();
    }
    if maintenance_shutdown {
        recovery.reached(MaintenanceRecoveryBoundary::DatabaseClosed);
    }
    let trigger_result = match trigger {
        ReadyProcessTrigger::Command => stdin_thread
            .take()
            .ok_or(DaemonError::ShutdownReaderPanicked)?
            .join()
            .map(|()| ReadyProcessCompletion::Stopped)
            .map_err(|_| DaemonError::ShutdownReaderPanicked),
        ReadyProcessTrigger::ShutdownInputFailure => {
            if let Some(stdin_thread) = stdin_thread.take() {
                let _ = stdin_thread.join();
            }
            Err(DaemonError::ShutdownInput)
        }
        ReadyProcessTrigger::Signal(Ok(())) => Ok(ReadyProcessCompletion::Stopped),
        ReadyProcessTrigger::Signal(Err(source)) => Err(DaemonError::ShutdownSignal(source)),
        ReadyProcessTrigger::Runtime(reason) => {
            // Non-secret enum discriminant only; kind=runtime_stopped alone is
            // not enough to distinguish Integrity vs SupervisionStateCorrupted.
            crate::operational_logging::emit(
                crate::operational_logging::OperationalEvent::RuntimeStopped(reason),
            );
            Err(DaemonError::RuntimeStopped)
        }
        ReadyProcessTrigger::Transport(Ok(Ok(()))) => Err(DaemonError::TransportEnded),
        ReadyProcessTrigger::Transport(Ok(Err(_))) => Err(DaemonError::Transport),
        ReadyProcessTrigger::Transport(Err(_)) => Err(DaemonError::TransportTask),
        ReadyProcessTrigger::McpTransport(Ok(())) => Err(DaemonError::McpTransportEnded),
        ReadyProcessTrigger::McpTransport(Err(source)) => Err(DaemonError::McpStop(source)),
        ReadyProcessTrigger::HttpTransport(Ok(())) => Err(DaemonError::HttpTransportEnded),
        ReadyProcessTrigger::HttpTransport(Err(source)) => Err(DaemonError::HttpStop(source)),
        ReadyProcessTrigger::Maintenance(trigger) => {
            Ok(ReadyProcessCompletion::Maintenance(trigger))
        }
        ReadyProcessTrigger::OnlineRestoreCutover(prepared) => {
            Ok(ReadyProcessCompletion::OnlineRestoreCutover(prepared))
        }
        ReadyProcessTrigger::DemoteToFollower(_) => Err(DaemonError::MaintenanceDriver),
    };

    if notification_stop_failed {
        return Err(DaemonError::NotificationShutdown);
    }
    graph_result
        .map(|_| ())
        .map_err(DaemonError::GraphShutdown)?;
    transport_result?;
    mcp_result.map_err(DaemonError::McpStop)?;
    http_result.map_err(DaemonError::HttpStop)?;
    trigger_result
}

async fn wait_for_hosted_mcp(hosted_mcp: &mut Option<HostedMcp>) -> Result<(), HostedMcpStopError> {
    match hosted_mcp.as_mut() {
        Some(hosted_mcp) => hosted_mcp.completed().await,
        None => std::future::pending().await,
    }
}

async fn wait_for_hosted_http(
    hosted_http: &mut Option<HostedHttp>,
) -> Result<(), HostedHttpStopError> {
    match hosted_http.as_mut() {
        Some(hosted_http) => hosted_http.completed().await,
        None => std::future::pending().await,
    }
}

async fn wait_for_online_migration_worker(
    worker: &mut Option<crate::online_migration_driver::RunningOnlineMigrationWorker>,
) -> Result<Result<crate::online_migration_driver::OnlineMigrationBackgroundOutcome, ()>, JoinError>
{
    match worker.as_mut() {
        Some(running) => (&mut running.join).await,
        None => std::future::pending().await,
    }
}

async fn wait_for_shutdown_input(
    shutdown: &mut Option<ShutdownReceiver>,
) -> Option<ReadyProcessTrigger> {
    let Some(receiver) = shutdown.as_mut() else {
        return std::future::pending().await;
    };
    match receiver.await {
        Ok(Ok(ShutdownInput::Command)) => Some(ReadyProcessTrigger::Command),
        Ok(Ok(ShutdownInput::Eof)) => {
            *shutdown = None;
            None
        }
        Ok(Err(_)) | Err(_) => Some(ReadyProcessTrigger::ShutdownInputFailure),
    }
}

fn publish_readiness(endpoint: &HostedGrpcEndpoint) -> Result<(), DaemonError> {
    // Stderr, not stdout: the readiness stream is a checked lifecycle protocol
    // whose first line must be the ready line within a fixed byte bound, so an
    // extra stdout line is a protocol violation rather than a log entry.
    // Stderr is already this process's diagnostic channel and carries the
    // startup-selection line beside this one.
    emit_diagnostic(Diagnostic::Startup);
    let stdout = io::stdout();
    let mut stdout = stdout.lock();
    writeln!(stdout, "{READY_PROTOCOL}\t{endpoint}").map_err(DaemonError::Readiness)?;
    stdout.flush().map_err(DaemonError::Readiness)
}

fn spawn_shutdown_reader() -> Result<(ShutdownReceiver, JoinHandle<()>), DaemonError> {
    let (sender, receiver) = oneshot::channel();
    let handle = thread::Builder::new()
        .name("riffdb-shutdown-input".to_owned())
        .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
        .spawn(move || {
            let stdin = io::stdin();
            let result = read_shutdown_command(&mut stdin.lock());
            let _ = sender.send(result);
        })
        .map_err(DaemonError::ShutdownReader)?;
    Ok((receiver, handle))
}

fn read_shutdown_command(reader: &mut impl Read) -> Result<ShutdownInput, ShutdownCommandError> {
    let mut command = [0_u8; SHUTDOWN_COMMAND.len()];
    let mut received = 0;
    while received < command.len() {
        let count = reader
            .read(&mut command[received..])
            .map_err(|_| ShutdownCommandError)?;
        if count == 0 {
            return if received == 0 {
                Ok(ShutdownInput::Eof)
            } else {
                Err(ShutdownCommandError)
            };
        }
        received += count;
    }
    if command == SHUTDOWN_COMMAND {
        Ok(ShutdownInput::Command)
    } else {
        Err(ShutdownCommandError)
    }
}

#[cfg(unix)]
struct ProductionShutdownSignal {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl ProductionShutdownSignal {
    fn register() -> Result<Self, io::Error> {
        use tokio::signal::unix::{SignalKind, signal};

        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn received(&mut self) -> Result<(), io::Error> {
        tokio::select! {
            value = self.interrupt.recv() => value.ok_or_else(signal_stream_closed),
            value = self.terminate.recv() => value.ok_or_else(signal_stream_closed),
        }
    }

    async fn take_pending(&mut self) -> Result<bool, io::Error> {
        tokio::select! {
            biased;
            result = self.received() => result.map(|()| true),
            () = tokio::task::yield_now() => Ok(false),
        }
    }
}

#[cfg(not(unix))]
struct ProductionShutdownSignal;

#[cfg(not(unix))]
impl ProductionShutdownSignal {
    fn register() -> Result<Self, io::Error> {
        Ok(Self)
    }

    async fn received(&mut self) -> Result<(), io::Error> {
        tokio::signal::ctrl_c().await
    }

    async fn take_pending(&mut self) -> Result<bool, io::Error> {
        tokio::select! {
            biased;
            result = self.received() => result.map(|()| true),
            () = tokio::task::yield_now() => Ok(false),
        }
    }
}

#[cfg(unix)]
fn signal_stream_closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "shutdown signal stream closed")
}

#[derive(Clone, Debug)]
enum HostedGrpcEndpoint {
    Tcp(SocketAddr),
    LocalSocket,
}

impl fmt::Display for HostedGrpcEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(address) => address.fmt(formatter),
            Self::LocalSocket => formatter.write_str("local-socket"),
        }
    }
}

#[cfg(unix)]
struct BoundLocalSocket {
    path: PathBuf,
    device: u64,
    inode: u64,
}

#[cfg(unix)]
impl Drop for BoundLocalSocket {
    fn drop(&mut self) {
        let Ok(metadata) = fs::symlink_metadata(&self.path) else {
            return;
        };
        if metadata.file_type().is_socket()
            && metadata.dev() == self.device
            && metadata.ino() == self.inode
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

struct HostedGrpc {
    endpoint: HostedGrpcEndpoint,
    rebind_config: ApplicationListenerConfig,
    drain_limit: Duration,
    #[cfg(unix)]
    _local_socket: Option<BoundLocalSocket>,
    shutdown: Option<oneshot::Sender<()>>,
    task: TokioJoinHandle<Result<(), tonic::transport::Error>>,
    /// The control plane's cluster listener, when one is configured.
    cluster: Option<ClusterListener>,
}

/// The dedicated cluster listener of a configured control plane (ADR-0393
/// decision 1): direct TLS that always requires a client certificate
/// verified against the member CA, serving the control-plane service and
/// member replication streams and nothing else. The application listener
/// never serves the control-plane service or a member's stream.
struct ClusterListener {
    drain_limit: Duration,
    shutdown: Option<oneshot::Sender<()>>,
    task: TokioJoinHandle<Result<(), tonic::transport::Error>>,
}

impl ClusterListener {
    fn bind(application: &GrpcApplication) -> Result<Option<Self>, DaemonError> {
        let Some(listener) = crate::control_plane_host::cluster_listener() else {
            return Ok(None);
        };
        let listener = listener.map_err(|_| DaemonError::TlsConfiguration)?;
        // The member CA is mandatory here; a listener without one would hand
        // the control plane connections that presented no leaf.
        if listener.tls().client_ca_certificate().is_none() {
            return Err(DaemonError::TlsConfiguration);
        }
        // The member CRL, when configured, is checked at every handshake
        // and reloaded with the rest of the snapshot (ADR-0393 decision 10).
        let identity = ReloadableTlsIdentity::load_with_revocation_list(
            &listener,
            crate::control_plane_host::cluster_revocation_list(),
        )?;
        let incoming = TcpIncoming::bind(listener.listen_address())
            .map_err(DaemonError::Listener)?
            .with_nodelay(Some(true));
        let bounds = listener.bounds();
        let incoming = ReloadingTlsIncoming::new(
            BoundedIncoming::new(
                incoming,
                bounds.max_connections(),
                bounds.idle_timeout(),
                bounds.max_pre_auth_connections_per_peer(),
            ),
            identity,
            bounds,
        );
        let router = cluster_router(
            Server::builder(),
            &application.for_cluster_listener(),
            bounds,
        );
        let (shutdown, stopped) = oneshot::channel();
        let task =
            tokio::spawn(router.serve_with_incoming_shutdown(incoming, shutdown_signal(stopped)));
        Ok(Some(Self {
            drain_limit: bounds.drain_timeout(),
            shutdown: Some(shutdown),
            task,
        }))
    }

    async fn drain_after_signal(&mut self) -> Result<(), DaemonError> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        let completion = tokio::time::timeout(self.drain_limit, &mut self.task)
            .await
            .map_err(|_| DaemonError::TransportDrainTimeout)?;
        classify_transport_completion(&completion)
    }
}

impl HostedGrpc {
    fn bind(
        config: ApplicationListenerConfig,
        application: &GrpcApplication,
    ) -> Result<Self, DaemonError> {
        // Under a control plane every listener binds member streams
        // (ADR-0393 decision 8): an application listener refuses a stream
        // naming a member's hold, and only the cluster listener serves one.
        let application = if crate::control_plane_host::hosted() {
            application.clone().with_control_plane()
        } else {
            application.clone()
        };
        let cluster = ClusterListener::bind(&application)?;
        let mut hosted = Self::bind_application(config, &application)?;
        hosted.cluster = cluster;
        Ok(hosted)
    }

    fn bind_application(
        config: ApplicationListenerConfig,
        application: &GrpcApplication,
    ) -> Result<Self, DaemonError> {
        let (shutdown, stopped) = oneshot::channel();
        match config {
            ApplicationListenerConfig::LoopbackCleartext(listener) => {
                let address = listener.listen_address();
                // HTTP/2 emits small control and data frames independently. Leaving
                // Nagle enabled on the accepted side couples those frames to the peer's
                // delayed-ACK timer and adds a repeatable ~40 ms to otherwise local
                // unary calls. The public client already enables TCP_NODELAY.
                let incoming = TcpIncoming::bind(address)
                    .map_err(DaemonError::Listener)?
                    .with_nodelay(Some(true));
                let local_address = incoming.local_addr().map_err(DaemonError::Listener)?;
                let bounds = ListenerBounds::alpha_default();
                let incoming = BoundedIncoming::new(
                    incoming,
                    bounds.max_connections(),
                    bounds.idle_timeout(),
                    bounds.max_pre_auth_connections_per_peer(),
                );
                let rebind_config = ApplicationListenerConfig::LoopbackCleartext(
                    LoopbackCleartextListener::new(local_address)
                        .map_err(|_| DaemonError::GrpcConfiguration)?,
                );
                let router = application_router(Server::builder(), application, Some(bounds));
                let task = tokio::spawn(
                    router.serve_with_incoming_shutdown(incoming, shutdown_signal(stopped)),
                );
                Ok(Self {
                    endpoint: HostedGrpcEndpoint::Tcp(local_address),
                    rebind_config,
                    drain_limit: TRANSPORT_DRAIN_LIMIT,
                    #[cfg(unix)]
                    _local_socket: None,
                    shutdown: Some(shutdown),
                    task,
                    cluster: None,
                })
            }
            ApplicationListenerConfig::DirectTls(listener) => {
                let identity = ReloadableTlsIdentity::load(&listener)?;
                let incoming = TcpIncoming::bind(listener.listen_address())
                    .map_err(DaemonError::Listener)?
                    .with_nodelay(Some(true));
                let local_address = incoming.local_addr().map_err(DaemonError::Listener)?;
                let bounds = listener.bounds();
                let incoming = ReloadingTlsIncoming::new(
                    BoundedIncoming::new(
                        incoming,
                        bounds.max_connections(),
                        bounds.idle_timeout(),
                        bounds.max_pre_auth_connections_per_peer(),
                    ),
                    identity,
                    bounds,
                );
                let router = application_router(
                    Server::builder(),
                    &application.for_confidential_listener(),
                    Some(bounds),
                );
                let rebind_config = ApplicationListenerConfig::DirectTls(listener);
                let task = tokio::spawn(
                    router.serve_with_incoming_shutdown(incoming, shutdown_signal(stopped)),
                );
                Ok(Self {
                    endpoint: HostedGrpcEndpoint::Tcp(local_address),
                    rebind_config,
                    drain_limit: bounds.drain_timeout(),
                    #[cfg(unix)]
                    _local_socket: None,
                    shutdown: Some(shutdown),
                    task,
                    cluster: None,
                })
            }
            ApplicationListenerConfig::LocalSocket(listener) => {
                #[cfg(unix)]
                {
                    let (incoming, guard) = bind_local_socket(&listener)?;
                    let bounds = listener.bounds();
                    let router = application_router(
                        Server::builder(),
                        &application.for_confidential_listener(),
                        Some(bounds),
                    );
                    let rebind_config = ApplicationListenerConfig::LocalSocket(listener);
                    let task = tokio::spawn(router.serve_with_incoming_shutdown(
                        BoundedIncoming::new(
                            incoming,
                            bounds.max_connections(),
                            bounds.idle_timeout(),
                            bounds.max_pre_auth_connections_per_peer(),
                        ),
                        shutdown_signal(stopped),
                    ));
                    Ok(Self {
                        endpoint: HostedGrpcEndpoint::LocalSocket,
                        rebind_config,
                        drain_limit: bounds.drain_timeout(),
                        _local_socket: Some(guard),
                        shutdown: Some(shutdown),
                        task,
                        cluster: None,
                    })
                }
                #[cfg(not(unix))]
                {
                    let _ = listener;
                    let _ = stopped;
                    Err(DaemonError::LocalSocketUnsupported)
                }
            }
        }
    }

    const fn endpoint(&self) -> &HostedGrpcEndpoint {
        &self.endpoint
    }

    fn rebind_config(&self) -> ApplicationListenerConfig {
        self.rebind_config.clone()
    }

    #[cfg(test)]
    const fn tcp_address(&self) -> Option<SocketAddr> {
        match self.endpoint {
            HostedGrpcEndpoint::Tcp(address) => Some(address),
            HostedGrpcEndpoint::LocalSocket => None,
        }
    }

    fn is_finished(&self) -> bool {
        self.task.is_finished()
            || self
                .cluster
                .as_ref()
                .is_some_and(|cluster| cluster.task.is_finished())
    }

    async fn drain_after_signal(&mut self) -> Result<(), DaemonError> {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        // Both listeners drain at once, each within its own bound.
        let cluster = async {
            match self.cluster.as_mut() {
                Some(cluster) => cluster.drain_after_signal().await,
                None => Ok(()),
            }
        };
        let application = async {
            let completion = tokio::time::timeout(self.drain_limit, &mut self.task)
                .await
                .map_err(|_| DaemonError::TransportDrainTimeout)?;
            classify_transport_completion(&completion)
        };
        let (application, cluster) = tokio::join!(application, cluster);
        application.and(cluster)
    }

    /// Waits until a listener stops on its own. The cluster listener ending
    /// first ends the transport like the application listener ending.
    async fn completed(&mut self) -> Result<(), DaemonError> {
        let Some(cluster) = self.cluster.as_mut() else {
            let completion = (&mut self.task).await;
            return classify_transport_completion(&completion);
        };
        let completion = tokio::select! {
            completion = &mut self.task => completion,
            completion = &mut cluster.task => completion,
        };
        classify_transport_completion(&completion)
    }
}

fn application_router(
    mut builder: Server,
    application: &GrpcApplication,
    bounds: Option<ListenerBounds>,
) -> tonic::transport::server::Router {
    if let Some(bounds) = bounds {
        builder = builder
            .max_concurrent_streams(bounds.max_streams_per_connection().get())
            .http2_keepalive_interval(Some(bounds.keepalive_interval()))
            .http2_keepalive_timeout(Some(bounds.keepalive_interval()))
            .timeout(REQUEST_DURATION_LIMIT);
    }
    let routes = tonic::service::Routes::new(application.contract_server())
        .add_service(application.command_server())
        .add_service(application.application_session_server())
        .add_service(application.query_server())
        .add_service(application.application_query_server())
        .add_service(application.commit_server())
        .add_service(application.event_server())
        .add_service(application.admin_server())
        .add_service(application.replication_server());
    let routes = routes
        .into_axum_router()
        .layer(axum::middleware::from_fn(crate::telemetry_ingress::grpc));
    builder.add_routes(routes.into())
}

/// The cluster listener's routes: the control-plane service and member
/// replication streams (ADR-0393 decisions 1 and 8, CPC-024).
fn cluster_router(
    builder: Server,
    application: &GrpcApplication,
    bounds: ListenerBounds,
) -> tonic::transport::server::Router {
    let mut builder = builder
        .max_concurrent_streams(bounds.max_streams_per_connection().get())
        .http2_keepalive_interval(Some(bounds.keepalive_interval()))
        .http2_keepalive_timeout(Some(bounds.keepalive_interval()))
        .timeout(REQUEST_DURATION_LIMIT);
    let routes = tonic::service::Routes::new(application.control_plane_server())
        .add_service(application.replication_server())
        .into_axum_router()
        .layer(axum::middleware::from_fn(crate::telemetry_ingress::grpc));
    builder.add_routes(routes.into())
}
async fn shutdown_signal(stopped: oneshot::Receiver<()>) {
    let _ = stopped.await;
}

struct BoundedIncoming<S> {
    incoming: Pin<Box<S>>,
    permits: Arc<Semaphore>,
    pre_auth_pool: crate::connection_auth::PreAuthAdmissionPool,
    idle_timeout: Duration,
    pre_auth_timeout: Duration,
}

impl<S> BoundedIncoming<S> {
    fn new(
        incoming: S,
        maximum_connections: NonZeroU32,
        idle_timeout: Duration,
        max_pre_auth_connections_per_peer: Option<NonZeroU32>,
    ) -> Self {
        let max_connections = maximum_connections.get() as usize;
        Self {
            incoming: Box::pin(incoming),
            permits: Arc::new(Semaphore::new(max_connections)),
            pre_auth_pool: crate::connection_auth::PreAuthAdmissionPool::with_per_peer_override(
                max_connections,
                max_pre_auth_connections_per_peer,
            ),
            idle_timeout,
            pre_auth_timeout: crate::connection_auth::pre_auth_timeout(idle_timeout),
        }
    }
}

// A duplex connection may be polled by two tasks. Each direction keeps its
// own registered timer waker; activity in either direction resets both idle
// timers, while the pre-authentication timers are never reset by raw transport
// I/O (including HTTP/2 keepalive PINGs) and are disarmed only upon successful
// application authentication.
struct AdmittedConnection<IO> {
    io: IO,
    _permit: OwnedSemaphorePermit,
    auth: Arc<crate::connection_auth::ConnectionAuthState>,
    idle_timeout: Duration,
    read_idle: Pin<Box<tokio::time::Sleep>>,
    write_idle: Pin<Box<tokio::time::Sleep>>,
    pre_auth_read: Pin<Box<tokio::time::Sleep>>,
    pre_auth_write: Pin<Box<tokio::time::Sleep>>,
}

impl<IO> AdmittedConnection<IO> {
    fn auth_state(&self) -> Arc<crate::connection_auth::ConnectionAuthState> {
        Arc::clone(&self.auth)
    }
}

#[cfg(test)]
#[path = "daemon_idle_tests.rs"]
mod idle_tests;

impl<S, IO, E> Stream for BoundedIncoming<S>
where
    S: Stream<Item = Result<IO, E>>,
    IO: crate::connection_auth::PreAuthPeerKey,
{
    type Item = Result<AdmittedConnection<IO>, E>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let item = match self.incoming.as_mut().poll_next(context) {
                Poll::Ready(Some(item)) => item,
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            };
            match item {
                Ok(io) => {
                    let peer_ip = io.pre_auth_peer_ip();
                    match (
                        Arc::clone(&self.permits).try_acquire_owned(),
                        self.pre_auth_pool.try_acquire(peer_ip),
                    ) {
                        (Ok(permit), Some(pre_auth_permit)) => {
                            let deadline = tokio::time::Instant::now() + self.pre_auth_timeout;
                            return Poll::Ready(Some(Ok(AdmittedConnection {
                                io,
                                _permit: permit,
                                auth: crate::connection_auth::ConnectionAuthState::unauthenticated_until(
                                    pre_auth_permit,
                                    deadline,
                                ),
                                idle_timeout: self.idle_timeout,
                                read_idle: Box::pin(tokio::time::sleep(self.idle_timeout)),
                                write_idle: Box::pin(tokio::time::sleep(self.idle_timeout)),
                                pre_auth_read: Box::pin(tokio::time::sleep_until(deadline)),
                                pre_auth_write: Box::pin(tokio::time::sleep_until(deadline)),
                            })));
                        }
                        _ => drop(io),
                    }
                }
                Err(error) => return Poll::Ready(Some(Err(error))),
            }
        }
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for AdmittedConnection<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.auth.is_authenticated() && self.pre_auth_read.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pre-authentication deadline elapsed",
            )));
        }
        if self.read_idle.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "connection idle limit elapsed",
            )));
        }
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.io).poll_read(context, buffer);
        if matches!(result, Poll::Ready(Ok(()))) && buffer.filled().len() > before {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for AdmittedConnection<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        if !self.auth.is_authenticated() && self.pre_auth_write.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pre-authentication deadline elapsed",
            )));
        }
        if self.write_idle.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "connection idle limit elapsed",
            )));
        }
        let result = Pin::new(&mut self.io).poll_write(context, buffer);
        if matches!(result, Poll::Ready(Ok(written)) if written > 0) {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.io).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.io).poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        if !self.auth.is_authenticated() && self.pre_auth_write.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "pre-authentication deadline elapsed",
            )));
        }
        if self.write_idle.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "connection idle limit elapsed",
            )));
        }
        let result = Pin::new(&mut self.io).poll_write_vectored(context, buffers);
        if matches!(result, Poll::Ready(Ok(written)) if written > 0) {
            let deadline = tokio::time::Instant::now() + self.idle_timeout;
            self.read_idle.as_mut().reset(deadline);
            self.write_idle.as_mut().reset(deadline);
        }
        result
    }
}

impl Connected for AdmittedConnection<tokio::net::TcpStream> {
    type ConnectInfo = crate::connection_auth::GrpcConnectInfoWithAuth;

    fn connect_info(&self) -> Self::ConnectInfo {
        crate::connection_auth::GrpcConnectInfoWithAuth {
            tcp: Some(self.io.connect_info()),
            #[cfg(unix)]
            uds: None,
            auth: self.auth_state(),
            peer_certificate: None,
        }
    }
}

#[cfg(unix)]
impl Connected for AdmittedConnection<tokio::net::UnixStream> {
    type ConnectInfo = crate::connection_auth::GrpcConnectInfoWithAuth;

    fn connect_info(&self) -> Self::ConnectInfo {
        crate::connection_auth::GrpcConnectInfoWithAuth {
            tcp: None,
            uds: Some(self.io.connect_info()),
            auth: self.auth_state(),
            peer_certificate: None,
        }
    }
}

type RawTlsConnection = tokio_rustls::server::TlsStream<AdmittedConnection<tokio::net::TcpStream>>;
type TlsConnection = GenerationDrainedConnection<RawTlsConnection>;
type TlsHandshake =
    Pin<Box<dyn Future<Output = Option<Result<TlsConnection, io::Error>>> + Send + 'static>>;

struct TlsReloadSignal {
    generation: AtomicU64,
    changed: Arc<Notify>,
}

impl TlsReloadSignal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            generation: AtomicU64::new(0),
            changed: Arc::new(Notify::new()),
        })
    }

    fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn publish_successor(&self) -> u64 {
        let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        self.changed.notify_waiters();
        generation
    }
}

struct TlsHandshakeSnapshot {
    config: Arc<tokio_rustls::rustls::ServerConfig>,
    generation: u64,
    signal: Arc<TlsReloadSignal>,
}

struct GenerationDrainedConnection<IO> {
    io: IO,
    accepted_generation: u64,
    signal: Arc<TlsReloadSignal>,
    changed: Pin<Box<OwnedNotified>>,
    drain_timeout: Duration,
    drain: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<IO> GenerationDrainedConnection<IO> {
    fn new(
        io: IO,
        accepted_generation: u64,
        signal: Arc<TlsReloadSignal>,
        drain_timeout: Duration,
    ) -> Self {
        let changed = Box::pin(Arc::clone(&signal.changed).notified_owned());
        Self {
            io,
            accepted_generation,
            signal,
            changed,
            drain_timeout,
            drain: None,
        }
    }

    fn check_rotation(&mut self, context: &mut Context<'_>) -> io::Result<()> {
        if self.drain.is_none() {
            // Register the notification before the second generation read. This
            // closes the race where publication occurs between observing the
            // generation and parking the connection task.
            if self.changed.as_mut().poll(context).is_ready() {
                self.changed = Box::pin(Arc::clone(&self.signal.changed).notified_owned());
            }
            if self.signal.current_generation() != self.accepted_generation {
                self.drain = Some(Box::pin(tokio::time::sleep(self.drain_timeout)));
            }
        }
        if self
            .drain
            .as_mut()
            .is_some_and(|drain| drain.as_mut().poll(context).is_ready())
        {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "TLS identity rotation drain limit elapsed",
            ));
        }
        Ok(())
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for GenerationDrainedConnection<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_read(context, buffer)
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for GenerationDrainedConnection<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_write(context, buffer)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_write_vectored(context, buffers)
    }
}

impl Connected for GenerationDrainedConnection<RawTlsConnection> {
    type ConnectInfo = crate::connection_auth::GrpcConnectInfoWithAuth;

    fn connect_info(&self) -> Self::ConnectInfo {
        let (admitted, session) = self.io.get_ref();
        crate::connection_auth::GrpcConnectInfoWithAuth {
            tcp: Some(admitted.io.connect_info()),
            #[cfg(unix)]
            uds: None,
            auth: admitted.auth_state(),
            // rustls reports peer certificates only after verifying the chain
            // against the configured client CA.
            peer_certificate: session
                .peer_certificates()
                .and_then(|chain| chain.first())
                .map(|leaf| riffdb_api_grpc::VerifiedPeerCertificate::new(leaf.as_ref())),
        }
    }
}

struct ReloadingTlsIncoming {
    incoming: BoundedIncoming<TcpIncoming>,
    incoming_ended: bool,
    handshakes: FuturesUnordered<TlsHandshake>,
    identity: ReloadableTlsIdentity,
    handshake_timeout: Duration,
    maximum_handshakes: usize,
    renewal_timer: Option<Pin<Box<tokio::time::Interval>>>,
}

impl ReloadingTlsIncoming {
    fn new(
        incoming: BoundedIncoming<TcpIncoming>,
        identity: ReloadableTlsIdentity,
        bounds: ListenerBounds,
    ) -> Self {
        let renewal_timer = identity.has_auto_issue_renewal().then(|| {
            let mut interval = tokio::time::interval(AUTO_ISSUE_RENEWAL_POLL_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            Box::pin(interval)
        });
        Self {
            incoming,
            incoming_ended: false,
            handshakes: FuturesUnordered::new(),
            identity,
            handshake_timeout: bounds.handshake_timeout(),
            maximum_handshakes: bounds.max_connections().get() as usize,
            renewal_timer,
        }
    }
}

impl Stream for ReloadingTlsIncoming {
    type Item = Result<TlsConnection, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if let Some(timer) = this.renewal_timer.as_mut() {
            while timer.as_mut().poll_tick(context).is_ready() {
                // F-189: proactively renew and reload auto-issued leaves while
                // idle so the first post-idle handshake never observes an
                // expired leaf certificate.
                this.identity.poll_auto_issue_reload_and_renewal();
            }
        }
        'poll: loop {
            while !self.incoming_ended && self.handshakes.len() < self.maximum_handshakes {
                match Pin::new(&mut self.incoming).poll_next(context) {
                    Poll::Ready(Some(Ok(connection))) => {
                        let snapshot = self.identity.snapshot_for_new_handshake();
                        let timeout = self.handshake_timeout;
                        let drain_timeout = self.identity.drain_timeout;
                        self.handshakes.push(Box::pin(async move {
                            match tokio::time::timeout(
                                timeout,
                                TlsAcceptor::from(snapshot.config).accept(connection),
                            )
                            .await
                            {
                                Ok(Ok(connection)) => Some(Ok(GenerationDrainedConnection::new(
                                    connection,
                                    snapshot.generation,
                                    snapshot.signal,
                                    drain_timeout,
                                ))),
                                Ok(Err(_)) | Err(_) => None,
                            }
                        }));
                    }
                    Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                    Poll::Ready(None) => {
                        self.incoming_ended = true;
                        break;
                    }
                    Poll::Pending => break,
                }
            }
            match Pin::new(&mut self.handshakes).poll_next(context) {
                Poll::Ready(Some(Some(result))) => return Poll::Ready(Some(result)),
                Poll::Ready(Some(None)) => continue 'poll,
                Poll::Ready(None) if self.incoming_ended => return Poll::Ready(None),
                Poll::Ready(None) | Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TransportFileIdentity {
    bytes: u64,
    modified: Option<std::time::SystemTime>,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TlsFilePairIdentity {
    certificate: TransportFileIdentity,
    private_key: TransportFileIdentity,
    client_ca: Option<TransportFileIdentity>,
    client_crl: Option<TransportFileIdentity>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TlsAlpnProfile {
    Http2,
    Http1Tls13,
}

/// The one renewal owner of an auto-issued leaf certificate path (`F-189`).
///
/// gRPC, hosted MCP and HTTP ingress may be configured with the same
/// certificate files. Every identity loaded for a path shares this owner, so at
/// most one of them renews at a time, they share one retry schedule, and every
/// write of the files is serialized.
#[derive(Default)]
struct AutoIssueRenewalOwner {
    in_flight: std::sync::atomic::AtomicBool,
    next_retry_at: std::sync::Mutex<Option<std::time::Instant>>,
    failure_reported: std::sync::atomic::AtomicBool,
    files: std::sync::Mutex<()>,
}

/// Returns the process-wide owner for `certificate_path`. One entry exists per
/// configured auto-issue leaf path, which configuration bounds.
fn auto_issue_renewal_owner(certificate_path: &Path) -> Arc<AutoIssueRenewalOwner> {
    static OWNERS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::BTreeMap<PathBuf, Arc<AutoIssueRenewalOwner>>>,
    > = std::sync::OnceLock::new();
    let mut owners = OWNERS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Arc::clone(
        owners
            .entry(auto_issue_owner_key(certificate_path))
            .or_default(),
    )
}

/// Canonical spelling of a leaf path, so two configured spellings of one file
/// share an owner. A path that does not exist yet is resolved through its
/// directory; one that cannot be resolved at all keeps its configured spelling.
fn auto_issue_owner_key(certificate_path: &Path) -> PathBuf {
    if let Ok(canonical) = fs::canonicalize(certificate_path) {
        return canonical;
    }
    match (certificate_path.parent(), certificate_path.file_name()) {
        (Some(parent), Some(name)) => fs::canonicalize(parent)
            .map_or_else(|_| certificate_path.to_path_buf(), |dir| dir.join(name)),
        _ => certificate_path.to_path_buf(),
    }
}

struct AutoIssueRenewalState {
    listener_endpoint: riffdb_config::CanonicalHttpsEndpoint,
    ca_cert_path: PathBuf,
    ca_key_path: PathBuf,
    validity_days: u16,
    issue_client: bool,
    renew_at: std::time::SystemTime,
    owner: Arc<AutoIssueRenewalOwner>,
}

struct ReloadableTlsIdentity {
    certificate_path: PathBuf,
    private_key_path: PathBuf,
    client_ca_path: Option<PathBuf>,
    /// The client CA's revocation lists, checked for the client's leaf only.
    client_crl_path: Option<PathBuf>,
    expected_identity: TlsServerIdentity,
    alpn_profile: TlsAlpnProfile,
    current_files: TlsFilePairIdentity,
    current: Arc<tokio_rustls::rustls::ServerConfig>,
    signal: Arc<TlsReloadSignal>,
    drain_timeout: Duration,
    rejected_files: Option<TlsFilePairIdentity>,
    unavailable_reported: bool,
    auto_issue_renewal: Option<AutoIssueRenewalState>,
}

impl AutoIssueRenewalOwner {
    /// Reports a runtime renewal that failed closed, once per failure streak:
    /// the listener keeps serving the previous leaf and retries, so only the
    /// transition is an event. Returns whether an event was emitted.
    fn record_renewal_outcome(&self, renewed: bool) -> bool {
        if renewed {
            self.failure_reported.store(false, Ordering::Release);
            return false;
        }
        if self.failure_reported.swap(true, Ordering::AcqRel) {
            return false;
        }
        crate::operational_logging::emit(
            crate::operational_logging::OperationalEvent::TransportRenewalFailed,
        );
        true
    }
}

fn compute_leaf_renewal_time(cert_path: &Path) -> Option<std::time::SystemTime> {
    let (bytes, _) = read_transport_file(cert_path, MAX_CERTIFICATE_CHAIN_BYTES, false).ok()?;
    let pem = std::str::from_utf8(&bytes).ok()?;
    let (not_before, not_after) = riffdb_config::certificate_validity_window_unix(pem).ok()?;
    let lifetime = not_after.saturating_sub(not_before);
    let lead = (lifetime / 3).min(30 * 86_400);
    let renew_unix = not_after.saturating_sub(lead);
    Some(std::time::UNIX_EPOCH + Duration::from_secs(renew_unix))
}

impl ReloadableTlsIdentity {
    fn load(listener: &DirectTlsListenerConfig) -> Result<Self, DaemonError> {
        Self::load_with_profile(listener, TlsAlpnProfile::Http2)
    }

    fn load_with_profile(
        listener: &DirectTlsListenerConfig,
        alpn_profile: TlsAlpnProfile,
    ) -> Result<Self, DaemonError> {
        Self::load_full(listener, alpn_profile, None)
    }

    /// A listener whose client leaves are also checked against the PEM
    /// certificate revocation lists at `client_crl_path`, when given.
    fn load_with_revocation_list(
        listener: &DirectTlsListenerConfig,
        client_crl_path: Option<PathBuf>,
    ) -> Result<Self, DaemonError> {
        Self::load_full(listener, TlsAlpnProfile::Http2, client_crl_path)
    }

    fn load_full(
        listener: &DirectTlsListenerConfig,
        alpn_profile: TlsAlpnProfile,
        client_crl_path: Option<PathBuf>,
    ) -> Result<Self, DaemonError> {
        ensure_auto_issued_tls_files(listener)?;
        let certificate_path = listener.tls().certificate_chain().as_path().to_path_buf();
        let private_key_path = listener.tls().private_key().as_path().to_path_buf();
        let client_ca_path = listener
            .tls()
            .client_ca_certificate()
            .map(|path| path.as_path().to_path_buf());
        let expected_identity = listener.public_endpoint().identity().clone();
        let (current, current_files) = load_tls_snapshot(
            &certificate_path,
            &private_key_path,
            client_ca_path.as_deref(),
            client_crl_path.as_deref(),
            &expected_identity,
            alpn_profile,
        )?;
        let auto_issue_renewal = listener.tls().auto_issue().and_then(|auto| {
            let ca_cert_path = auto.ca_certificate().as_path().to_path_buf();
            let ca_key_path = auto.ca_private_key().as_path().to_path_buf();
            let issue_client = client_ca_path.as_deref() == Some(ca_cert_path.as_path());
            let renew_at = compute_leaf_renewal_time(&certificate_path)?;
            Some(AutoIssueRenewalState {
                listener_endpoint: listener.public_endpoint().clone(),
                ca_cert_path,
                ca_key_path,
                validity_days: auto.validity_days().get(),
                issue_client,
                renew_at,
                owner: auto_issue_renewal_owner(&certificate_path),
            })
        });
        Ok(Self {
            certificate_path,
            private_key_path,
            client_ca_path,
            client_crl_path,
            expected_identity,
            alpn_profile,
            current_files,
            current,
            signal: TlsReloadSignal::new(),
            drain_timeout: listener.bounds().drain_timeout(),
            rejected_files: None,
            unavailable_reported: false,
            auto_issue_renewal,
        })
    }

    fn has_auto_issue_renewal(&self) -> bool {
        self.auto_issue_renewal.is_some()
    }

    fn poll_auto_issue_reload_and_renewal(&mut self) {
        self.try_reload_tls_files();
        self.maybe_renew_auto_issued_leaf();
    }

    fn maybe_renew_auto_issued_leaf(&mut self) {
        struct InFlightResetGuard(Arc<AutoIssueRenewalOwner>);
        impl Drop for InFlightResetGuard {
            fn drop(&mut self) {
                self.0.in_flight.store(false, Ordering::Release);
            }
        }

        let Some(renewal) = self.auto_issue_renewal.as_ref() else {
            return;
        };
        if std::time::SystemTime::now() < renewal.renew_at {
            return;
        }
        let now_mono = std::time::Instant::now();
        if renewal
            .owner
            .next_retry_at
            .lock()
            .ok()
            .and_then(|guard| *guard)
            .is_some_and(|retry| now_mono < retry)
        {
            return;
        }
        if renewal.owner.in_flight.swap(true, Ordering::AcqRel) {
            return;
        }
        // F-189: Run blocking key generation and fsynced certificate writes off
        // the `Stream::poll_next` reactor thread; once written atomically, the
        // existing `tls_file_pair_identity` reload path picks up the new leaf.
        let certificate_path = self.certificate_path.clone();
        let private_key_path = self.private_key_path.clone();
        let ca_cert_path = renewal.ca_cert_path.clone();
        let ca_key_path = renewal.ca_key_path.clone();
        let client_ca_path = self.client_ca_path.clone();
        let listener_endpoint = renewal.listener_endpoint.clone();
        let validity_days = renewal.validity_days;
        let issue_client = renewal.issue_client;
        let owner = Arc::clone(&renewal.owner);
        tokio::task::spawn_blocking(move || {
            // F-189: RAII guard ensures `in_flight` resets even if renewal panics.
            let _in_flight_guard = InFlightResetGuard(Arc::clone(&owner));
            let renewed = renew_auto_issued_tls_files_at(
                &certificate_path,
                &private_key_path,
                &ca_cert_path,
                &ca_key_path,
                client_ca_path.as_deref(),
                &listener_endpoint,
                validity_days,
                issue_client,
                true,
            );
            owner.record_renewal_outcome(renewed.is_ok());
            if let Ok(mut retry_guard) = owner.next_retry_at.lock() {
                *retry_guard = if renewed.is_ok() {
                    // Brief cooldown so concurrent handshakes reload the newly
                    // written leaf before re-triggering keygen.
                    Some(std::time::Instant::now() + Duration::from_secs(5))
                } else {
                    Some(std::time::Instant::now() + Duration::from_secs(30))
                };
            }
        });
    }

    fn try_reload_tls_files(&mut self) {
        let observed = tls_file_pair_identity(
            &self.certificate_path,
            &self.private_key_path,
            self.client_ca_path.as_deref(),
            self.client_crl_path.as_deref(),
        );
        let Ok(observed) = observed else {
            if !self.unavailable_reported {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::TransportReloadRejected {
                        material: true,
                    },
                );
                self.unavailable_reported = true;
            }
            return;
        };
        self.unavailable_reported = false;
        if observed == self.current_files || self.rejected_files.as_ref() == Some(&observed) {
            return;
        }
        match load_tls_snapshot(
            &self.certificate_path,
            &self.private_key_path,
            self.client_ca_path.as_deref(),
            self.client_crl_path.as_deref(),
            &self.expected_identity,
            self.alpn_profile,
        ) {
            Ok((snapshot, files)) => {
                self.current = snapshot;
                self.current_files = files;
                self.rejected_files = None;
                if let Some(renewal) = self.auto_issue_renewal.as_mut()
                    && let Some(next_renew) = compute_leaf_renewal_time(&self.certificate_path)
                {
                    renewal.renew_at = next_renew;
                }
                self.signal.publish_successor();
            }
            Err(_) => {
                crate::operational_logging::emit(
                    crate::operational_logging::OperationalEvent::TransportReloadRejected {
                        material: false,
                    },
                );
                self.rejected_files = Some(observed);
                // F-189: Back off auto-renewal when reload rejects the written
                // files so subsequent handshakes do not spin keygen in a loop.
                if let Some(renewal) = self.auto_issue_renewal.as_ref()
                    && let Ok(mut retry_guard) = renewal.owner.next_retry_at.lock()
                {
                    *retry_guard = Some(std::time::Instant::now() + Duration::from_secs(30));
                }
            }
        }
    }

    fn snapshot_for_new_handshake(&mut self) -> TlsHandshakeSnapshot {
        // F-189: Reload newly written TLS files (updating `renew_at`) BEFORE
        // checking whether to spawn another renewal.
        self.try_reload_tls_files();
        self.maybe_renew_auto_issued_leaf();
        self.current_snapshot()
    }

    fn current_snapshot(&self) -> TlsHandshakeSnapshot {
        TlsHandshakeSnapshot {
            config: Arc::clone(&self.current),
            generation: self.signal.current_generation(),
            signal: Arc::clone(&self.signal),
        }
    }
}

/// Period of the idle renewal check shared by every direct-TLS listener.
const AUTO_ISSUE_RENEWAL_POLL_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) struct ReloadableHttp1TlsIdentity {
    identity: ReloadableTlsIdentity,
    /// Created on first poll, inside the listener's runtime.
    renewal_timer: Option<Pin<Box<tokio::time::Interval>>>,
}

impl ReloadableHttp1TlsIdentity {
    pub(crate) fn load(listener: &DirectTlsListenerConfig) -> Result<Self, HostedMcpStartError> {
        ReloadableTlsIdentity::load_with_profile(listener, TlsAlpnProfile::Http1Tls13)
            .map(|identity| Self {
                identity,
                renewal_timer: None,
            })
            .map_err(|_| HostedMcpStartError::Tls)
    }

    /// Drives the same proactive reload and renewal as the gRPC listener from
    /// an accept loop, so an idle hosted MCP or HTTP listener never serves its
    /// first handshake after idling with an expired auto-issued leaf (`F-189`).
    /// Returns whether a renewal check ran on this poll.
    pub(crate) fn poll_proactive_renewal(&mut self, context: &mut Context<'_>) -> bool {
        if !self.identity.has_auto_issue_renewal() {
            return false;
        }
        let timer = self.renewal_timer.get_or_insert_with(|| {
            let mut interval = tokio::time::interval(AUTO_ISSUE_RENEWAL_POLL_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            Box::pin(interval)
        });
        let mut checked = false;
        while timer.as_mut().poll_tick(context).is_ready() {
            self.identity.poll_auto_issue_reload_and_renewal();
            checked = true;
        }
        checked
    }

    pub(crate) fn acceptor_for_new_handshake(&mut self) -> TlsAcceptor {
        TlsAcceptor::from(self.identity.snapshot_for_new_handshake().config)
    }
}

#[cfg(test)]
pub(crate) fn load_http1_tls_acceptor(
    listener: &DirectTlsListenerConfig,
) -> Result<TlsAcceptor, HostedMcpStartError> {
    let mut identity = ReloadableHttp1TlsIdentity::load(listener)?;
    Ok(identity.acceptor_for_new_handshake())
}

pub(crate) fn ensure_auto_issued_tls_files(
    listener: &DirectTlsListenerConfig,
) -> Result<(), DaemonError> {
    let Some(auto) = listener.tls().auto_issue() else {
        return Ok(());
    };
    let cert_path = listener.tls().certificate_chain().as_path();
    let key_path = listener.tls().private_key().as_path();
    let ca_cert_path = auto.ca_certificate().as_path();
    let ca_key_path = auto.ca_private_key().as_path();
    let client_ca_path = listener
        .tls()
        .client_ca_certificate()
        .map(riffdb_config::ProtectedFilePath::as_path);
    let issue_client = client_ca_path == Some(ca_cert_path);
    renew_auto_issued_tls_files_at(
        cert_path,
        key_path,
        ca_cert_path,
        ca_key_path,
        client_ca_path,
        listener.public_endpoint(),
        auto.validity_days().get(),
        issue_client,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
fn renew_auto_issued_tls_files_at(
    cert_path: &Path,
    key_path: &Path,
    ca_cert_path: &Path,
    ca_key_path: &Path,
    client_ca_path: Option<&Path>,
    endpoint: &riffdb_config::CanonicalHttpsEndpoint,
    validity_days: u16,
    issue_client: bool,
    force_leaf_renewal: bool,
) -> Result<(), DaemonError> {
    // F-189: one writer at a time per leaf path, whichever listener asks.
    let owner = auto_issue_renewal_owner(cert_path);
    // The lock guards no data, only exclusion; a writer that panicked leaves
    // nothing to distrust, so poisoning must not disable renewal.
    let _files = owner
        .files
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let expected_identity = endpoint.identity();
    if !force_leaf_renewal
        && cert_path.exists()
        && key_path.exists()
        && ca_cert_path.exists()
        && ca_key_path.exists()
        && client_ca_path.is_none_or(Path::exists)
        && load_tls_snapshot(
            cert_path,
            key_path,
            client_ca_path,
            None,
            expected_identity,
            TlsAlpnProfile::Http2,
        )
        .is_ok()
    {
        match verify_auto_issued_cert_status(cert_path, ca_cert_path) {
            AutoIssuedCertStatus::Valid => return Ok(()),
            // F-189: CertNotValidYet (e.g. clock skew) MUST fail closed
            // without destructively regenerating CA or leaf files.
            AutoIssuedCertStatus::NotValidYet => return Err(DaemonError::TlsConfiguration),
            AutoIssuedCertStatus::ExpiredOrInvalid => {}
        }
    }

    if let Some(client_ca) = client_ca_path.filter(|path| *path != ca_cert_path) {
        load_client_ca_root_store(client_ca)?;
    }

    // F-189: If an existing local CA certificate or key is already present on
    // disk, NEVER silently mint a replacement CA and overwrite `ca.pem` (which
    // would invalidate every pinned client). Re-issue ONLY the leaf under the
    // existing CA, failing closed if the existing CA is expired, not-yet-valid,
    // near expiry, corrupt, or unreadable.
    let mut reused_existing_ca = false;
    let bundle = if ca_cert_path.exists() || ca_key_path.exists() {
        if !ca_cert_path.exists() || !ca_key_path.exists() {
            // Half a CA can neither sign nor be safely replaced.
            return Err(DaemonError::TlsAutoIssueCaMissing);
        }
        let (cert_bytes, _) = read_transport_file(ca_cert_path, MAX_CERTIFICATE_CHAIN_BYTES, false)
            .map_err(|_| DaemonError::TlsConfiguration)?;
        let ca_cert_pem =
            String::from_utf8(cert_bytes).map_err(|_| DaemonError::TlsConfiguration)?;
        let (ca_nb, ca_na) = riffdb_config::certificate_validity_window_unix(&ca_cert_pem)
            .map_err(|_| DaemonError::TlsConfiguration)?;
        let now_unix = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| DaemonError::TlsConfiguration)?
            .as_secs();
        if now_unix < ca_nb || now_unix >= ca_na {
            return Err(DaemonError::TlsConfiguration);
        }
        let (key_bytes, _) = read_transport_file(ca_key_path, MAX_PRIVATE_KEY_BYTES, true)
            .map_err(|_| DaemonError::TlsConfiguration)?;
        let ca_key_pem = String::from_utf8(key_bytes).map_err(|_| DaemonError::TlsConfiguration)?;
        let bundle = riffdb_config::reissue_leaf_bundle_from_ca_pem(
            &riffdb_config::SystemRandom::new(),
            &ca_cert_pem,
            &ca_key_pem,
            endpoint,
            validity_days,
            issue_client,
        )
        .map_err(|_| DaemonError::TlsConfiguration)?;
        reused_existing_ca = true;
        bundle
    } else if force_leaf_renewal {
        // Runtime leaf renewal must never mint a brand-new CA if the CA files disappeared.
        return Err(DaemonError::TlsAutoIssueCaMissing);
    } else if cert_path.exists() || key_path.exists() {
        // F-189: a leaf without its CA is not a first issuance. Minting a CA
        // here would silently replace the trust anchor every client pinned.
        // First issuance is exactly: no leaf and no CA.
        return Err(DaemonError::TlsAutoIssueCaMissing);
    } else {
        riffdb_config::issue_tls_bundle(
            &riffdb_config::SystemRandom::new(),
            endpoint,
            validity_days,
            issue_client,
        )
        .map_err(|_| DaemonError::TlsConfiguration)?
    };

    if !reused_existing_ca {
        riffdb_config::write_protected_pem_file(ca_cert_path, bundle.ca().certificate_pem(), false)
            .map_err(|_| DaemonError::TlsMaterial)?;
        riffdb_config::write_protected_pem_file(ca_key_path, bundle.ca().private_key_pem(), true)
            .map_err(|_| DaemonError::TlsMaterial)?;
    }
    riffdb_config::write_protected_pem_file(cert_path, bundle.server().certificate_pem(), false)
        .map_err(|_| DaemonError::TlsMaterial)?;
    riffdb_config::write_protected_pem_file(key_path, bundle.server().private_key_pem(), true)
        .map_err(|_| DaemonError::TlsMaterial)?;

    if let Some(client_identity) = bundle.client()
        && let Some(parent) = ca_cert_path.parent()
    {
        let client_cert = parent.join("client.pem");
        let client_key = parent.join("client.key");
        if client_cert != cert_path
            && client_cert != ca_cert_path
            && client_key != key_path
            && client_key != ca_key_path
        {
            let _ = riffdb_config::write_protected_pem_file(
                &client_cert,
                client_identity.certificate_pem(),
                false,
            );
            let _ = riffdb_config::write_protected_pem_file(
                &client_key,
                client_identity.private_key_pem(),
                true,
            );
        }
    }
    Ok(())
}

pub(crate) fn load_client_ca_root_store(
    client_ca_path: &Path,
) -> Result<(tokio_rustls::rustls::RootCertStore, TransportFileIdentity), DaemonError> {
    let (ca_bytes, ca_identity) =
        read_transport_file(client_ca_path, MAX_CERTIFICATE_CHAIN_BYTES, false)?;
    let mut reader = io::Cursor::new(&ca_bytes);
    let mut store = tokio_rustls::rustls::RootCertStore::empty();
    let mut count = 0_usize;
    for cert in CertificateDer::pem_reader_iter(&mut reader) {
        let cert = cert.map_err(|_| DaemonError::TlsConfiguration)?;
        count = count.checked_add(1).ok_or(DaemonError::TlsConfiguration)?;
        if count > 64 {
            return Err(DaemonError::TlsConfiguration);
        }
        store.add(cert).map_err(|_| DaemonError::TlsConfiguration)?;
    }
    if count == 0 {
        return Err(DaemonError::TlsConfiguration);
    }
    Ok((store, ca_identity))
}

/// Certificate revocation lists one CRL file may hold: as many as the CA
/// bundle it revokes under.
const MAX_REVOCATION_LISTS: usize = 64;

/// A PEM certificate revocation list file's lists.
pub(crate) type RevocationLists = Vec<rustls_pki_types::CertificateRevocationListDer<'static>>;

/// The PEM certificate revocation lists at `path` (ADR-0393 decision 10):
/// 1 to [`MAX_REVOCATION_LISTS`] `X509 CRL` blocks, within the certificate
/// byte bound, each of which rustls-webpki parses. Signatures are checked
/// against the issuing CA when a leaf is verified.
pub(crate) fn load_revocation_lists(
    path: &Path,
) -> Result<(RevocationLists, TransportFileIdentity), DaemonError> {
    use rustls_pki_types::CertificateRevocationListDer;
    let (bytes, identity) = read_transport_file(path, MAX_CERTIFICATE_CHAIN_BYTES, false)?;
    let lists = CertificateRevocationListDer::pem_slice_iter(&bytes)
        .take(MAX_REVOCATION_LISTS + 1)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| DaemonError::TlsConfiguration)?;
    if lists.is_empty() || lists.len() > MAX_REVOCATION_LISTS {
        return Err(DaemonError::TlsConfiguration);
    }
    for list in &lists {
        webpki::OwnedCertRevocationList::from_der(list.as_ref())
            .map_err(|_| DaemonError::TlsConfiguration)?;
    }
    Ok((lists, identity))
}

fn load_tls_snapshot(
    certificate_path: &Path,
    private_key_path: &Path,
    client_ca_path: Option<&Path>,
    client_crl_path: Option<&Path>,
    expected_identity: &TlsServerIdentity,
    alpn_profile: TlsAlpnProfile,
) -> Result<(Arc<tokio_rustls::rustls::ServerConfig>, TlsFilePairIdentity), DaemonError> {
    let (certificate_chain, certificate_identity) =
        read_transport_file(certificate_path, MAX_CERTIFICATE_CHAIN_BYTES, false)?;
    let (private_key, private_key_identity) =
        read_transport_file(private_key_path, MAX_PRIVATE_KEY_BYTES, true)?;
    verify_certificate_identity(&certificate_chain, expected_identity)?;
    let mut certificate_reader = io::Cursor::new(&certificate_chain);
    let certificates = CertificateDer::pem_reader_iter(&mut certificate_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| DaemonError::TlsConfiguration)?;
    if certificates.is_empty() {
        return Err(DaemonError::TlsConfiguration);
    }
    let private_key = Zeroizing::new(private_key);
    let private_key = PrivateKeyDer::from_pem_reader(io::Cursor::new(private_key.as_slice()))
        .map_err(|_| DaemonError::TlsConfiguration)?;
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let builder = match alpn_profile {
        TlsAlpnProfile::Http2 => {
            tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_safe_default_protocol_versions()
                .map_err(|_| DaemonError::TlsConfiguration)?
        }
        TlsAlpnProfile::Http1Tls13 => {
            tokio_rustls::rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
                .with_protocol_versions(&[&tokio_rustls::rustls::version::TLS13])
                .map_err(|_| DaemonError::TlsConfiguration)?
        }
    };
    let (mut config, client_ca_identity, client_crl_identity) = match client_ca_path {
        Some(ca_path) => {
            let (root_store, ca_identity) = load_client_ca_root_store(ca_path)?;
            let mut verifier =
                tokio_rustls::rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(root_store),
                    provider,
                );
            // etcd's peer CRL semantics: only the client's own leaf is looked
            // up; a leaf whose issuer has no list here, and an expired list,
            // are not refused.
            let crl_identity = match client_crl_path {
                Some(crl_path) => {
                    let (lists, identity) = load_revocation_lists(crl_path)?;
                    verifier = verifier
                        .with_crls(lists)
                        .only_check_end_entity_revocation()
                        .allow_unknown_revocation_status();
                    Some(identity)
                }
                None => None,
            };
            let verifier = verifier
                .build()
                .map_err(|_| DaemonError::TlsConfiguration)?;
            let cfg = builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certificates, private_key)
                .map_err(|_| DaemonError::TlsConfiguration)?;
            (cfg, Some(ca_identity), crl_identity)
        }
        // A revocation list revokes under a client CA; there is none.
        None if client_crl_path.is_some() => return Err(DaemonError::TlsConfiguration),
        None => {
            let cfg = builder
                .with_no_client_auth()
                .with_single_cert(certificates, private_key)
                .map_err(|_| DaemonError::TlsConfiguration)?;
            (cfg, None, None)
        }
    };
    match alpn_profile {
        TlsAlpnProfile::Http2 => config.alpn_protocols.push(b"h2".to_vec()),
        TlsAlpnProfile::Http1Tls13 => config.alpn_protocols.push(b"http/1.1".to_vec()),
    }
    Ok((
        Arc::new(config),
        TlsFilePairIdentity {
            certificate: certificate_identity,
            private_key: private_key_identity,
            client_ca: client_ca_identity,
            client_crl: client_crl_identity,
        },
    ))
}

pub(crate) fn read_transport_file(
    path: &Path,
    maximum_bytes: u64,
    private: bool,
) -> Result<(Vec<u8>, TransportFileIdentity), DaemonError> {
    let before = transport_file_identity(path, private)?;
    let file = fs::File::open(path).map_err(|_| DaemonError::TlsMaterial)?;
    let opened_metadata = file.metadata().map_err(|_| DaemonError::TlsMaterial)?;
    if !opened_metadata.is_file()
        || opened_metadata.len() == 0
        || opened_metadata.len() > maximum_bytes
        || !opened_file_matches_identity(&before, &opened_metadata)
    {
        return Err(DaemonError::TlsMaterial);
    }
    let mut contents = Vec::with_capacity(opened_metadata.len() as usize);
    file.take(maximum_bytes.saturating_add(1))
        .read_to_end(&mut contents)
        .map_err(|_| DaemonError::TlsMaterial)?;
    if contents.is_empty() || contents.len() as u64 > maximum_bytes {
        return Err(DaemonError::TlsMaterial);
    }
    let after = transport_file_identity(path, private)?;
    if after != before {
        return Err(DaemonError::TlsMaterial);
    }
    Ok((contents, after))
}

fn tls_file_pair_identity(
    certificate_path: &Path,
    private_key_path: &Path,
    client_ca_path: Option<&Path>,
    client_crl_path: Option<&Path>,
) -> Result<TlsFilePairIdentity, DaemonError> {
    let client_ca = match client_ca_path {
        Some(ca_path) => Some(transport_file_identity(ca_path, false)?),
        None => None,
    };
    let client_crl = match client_crl_path {
        Some(crl_path) => Some(transport_file_identity(crl_path, false)?),
        None => None,
    };
    Ok(TlsFilePairIdentity {
        certificate: transport_file_identity(certificate_path, false)?,
        private_key: transport_file_identity(private_key_path, true)?,
        client_ca,
        client_crl,
    })
}

pub(crate) fn transport_file_identity(
    path: &Path,
    private: bool,
) -> Result<TransportFileIdentity, DaemonError> {
    let metadata = fs::symlink_metadata(path).map_err(|_| DaemonError::TlsMaterial)?;
    if !metadata.file_type().is_file() || metadata.len() == 0 {
        return Err(DaemonError::TlsMaterial);
    }
    #[cfg(unix)]
    {
        let forbidden = if private { 0o077 } else { 0o022 };
        if metadata.permissions().mode() & forbidden != 0 {
            return Err(DaemonError::TlsMaterialPermissions);
        }
    }
    Ok(TransportFileIdentity {
        bytes: metadata.len(),
        modified: metadata.modified().ok(),
        #[cfg(unix)]
        device: metadata.dev(),
        #[cfg(unix)]
        inode: metadata.ino(),
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AutoIssuedCertStatus {
    Valid,
    NotValidYet,
    ExpiredOrInvalid,
}

fn verify_auto_issued_cert_status(cert_path: &Path, ca_cert_path: &Path) -> AutoIssuedCertStatus {
    let Ok((cert_bytes, _)) = read_transport_file(cert_path, MAX_CERTIFICATE_CHAIN_BYTES, false)
    else {
        return AutoIssuedCertStatus::ExpiredOrInvalid;
    };
    let Ok((ca_bytes, _)) = read_transport_file(ca_cert_path, MAX_CERTIFICATE_CHAIN_BYTES, false)
    else {
        return AutoIssuedCertStatus::ExpiredOrInvalid;
    };
    let mut cert_reader = io::Cursor::new(&cert_bytes);
    let Some(Ok(cert_der)) = CertificateDer::pem_reader_iter(&mut cert_reader).next() else {
        return AutoIssuedCertStatus::ExpiredOrInvalid;
    };
    let mut ca_reader = io::Cursor::new(&ca_bytes);
    let Some(Ok(ca_der)) = CertificateDer::pem_reader_iter(&mut ca_reader).next() else {
        return AutoIssuedCertStatus::ExpiredOrInvalid;
    };
    let Ok(end_entity) = webpki::EndEntityCert::try_from(&cert_der) else {
        return AutoIssuedCertStatus::ExpiredOrInvalid;
    };
    let Ok(anchor) = webpki::anchor_from_trusted_cert(&ca_der) else {
        return AutoIssuedCertStatus::ExpiredOrInvalid;
    };
    let now = tokio_rustls::rustls::pki_types::UnixTime::now();
    match end_entity.verify_for_usage(
        webpki::ALL_VERIFICATION_ALGS,
        &[anchor],
        &[],
        now,
        webpki::KeyUsage::server_auth(),
        None,
        None,
    ) {
        Ok(_) => AutoIssuedCertStatus::Valid,
        Err(webpki::Error::CertNotValidYet { .. }) => AutoIssuedCertStatus::NotValidYet,
        Err(_) => AutoIssuedCertStatus::ExpiredOrInvalid,
    }
}

fn verify_certificate_identity(
    certificate_chain: &[u8],
    expected: &TlsServerIdentity,
) -> Result<(), DaemonError> {
    let mut reader = io::Cursor::new(certificate_chain);
    let certificate = CertificateDer::pem_reader_iter(&mut reader)
        .next()
        .ok_or(DaemonError::TlsConfiguration)?
        .map_err(|_| DaemonError::TlsConfiguration)?;
    let certificate =
        webpki::EndEntityCert::try_from(&certificate).map_err(|_| DaemonError::TlsConfiguration)?;
    let expected =
        ServerName::try_from(expected.as_str()).map_err(|_| DaemonError::TlsConfiguration)?;
    certificate
        .verify_is_valid_for_subject_name(&expected)
        .map_err(|_| DaemonError::TlsConfiguration)
}

#[cfg(unix)]
fn opened_file_matches_identity(identity: &TransportFileIdentity, opened: &fs::Metadata) -> bool {
    identity.device == opened.dev() && identity.inode == opened.ino()
}

#[cfg(not(unix))]
fn opened_file_matches_identity(identity: &TransportFileIdentity, opened: &fs::Metadata) -> bool {
    identity.bytes == opened.len() && identity.modified == opened.modified().ok()
}

#[cfg(unix)]
fn bind_local_socket(
    listener: &LocalSocketListenerConfig,
) -> Result<(UnixListenerStream, BoundLocalSocket), DaemonError> {
    let path = listener.path();
    let parent = path.parent().ok_or(DaemonError::LocalSocketConfiguration)?;
    let parent_metadata =
        fs::symlink_metadata(parent).map_err(|_| DaemonError::LocalSocketConfiguration)?;
    if !parent_metadata.file_type().is_dir() || parent_metadata.permissions().mode() & 0o022 != 0 {
        return Err(DaemonError::LocalSocketPermissions);
    }
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Ok(_) | Err(_) => return Err(DaemonError::LocalSocketOccupied),
    }
    let socket = tokio::net::UnixListener::bind(path).map_err(DaemonError::Listener)?;
    fs::set_permissions(path, fs::Permissions::from_mode(listener.access().mode()))
        .map_err(|_| DaemonError::LocalSocketPermissions)?;
    let metadata = fs::symlink_metadata(path).map_err(|_| DaemonError::LocalSocketPermissions)?;
    if !metadata.file_type().is_socket()
        || metadata.permissions().mode() & 0o777 != listener.access().mode()
    {
        return Err(DaemonError::LocalSocketPermissions);
    }
    let guard = BoundLocalSocket {
        path: path.to_path_buf(),
        device: metadata.dev(),
        inode: metadata.ino(),
    };
    Ok((UnixListenerStream::new(socket), guard))
}

fn classify_transport_completion(
    completion: &Result<Result<(), tonic::transport::Error>, JoinError>,
) -> Result<(), DaemonError> {
    match completion {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err(DaemonError::Transport),
        Err(_) => Err(DaemonError::TransportTask),
    }
}

fn transport_is_terminal(result: &Result<(), DaemonError>) -> bool {
    !matches!(result, Err(DaemonError::TransportDrainTimeout))
}

fn mcp_transport_is_terminal(result: &Result<(), HostedMcpStopError>) -> bool {
    !matches!(result, Err(HostedMcpStopError::DrainTimeout))
}

fn http_transport_is_terminal(result: &Result<(), HostedHttpStopError>) -> bool {
    !matches!(result, Err(HostedHttpStopError::DrainTimeout))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ShutdownCommandError;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ShutdownInput {
    Command,
    Eof,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MaintenanceStartupOrigin {
    BackupRootDirectory,
    ReceiptReconciliation,
    TargetRecoveryInspection,
}

impl MaintenanceStartupOrigin {
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::BackupRootDirectory => "backup_root_directory",
            Self::ReceiptReconciliation => "receipt_reconciliation",
            Self::TargetRecoveryInspection => "target_recovery_inspection",
        }
    }

    #[must_use]
    pub(crate) const fn setting(self) -> &'static str {
        match self {
            Self::BackupRootDirectory => "backup_root",
            Self::ReceiptReconciliation => "maintenance_receipts",
            Self::TargetRecoveryInspection => "database_path",
        }
    }

    #[must_use]
    pub(crate) const fn fix(self, kind: riffdb_storage_api::StorageErrorKind) -> &'static str {
        use riffdb_storage_api::StorageErrorKind;
        match (self, kind) {
            (Self::BackupRootDirectory, StorageErrorKind::Unavailable) => {
                "ensure_backup_root_is_writable_and_owned_by_server_uid"
            }
            (Self::BackupRootDirectory, StorageErrorKind::CorruptData) => {
                "remove_symlinks_and_non_directory_entries_from_backup_root"
            }
            (Self::BackupRootDirectory, _) => {
                "verify_disjoint_canonical_backup_root_and_database_path"
            }
            (Self::ReceiptReconciliation, StorageErrorKind::CorruptData) => {
                "inspect_corrupt_maintenance_receipts_and_restore_from_verified_backup"
            }
            (Self::ReceiptReconciliation, StorageErrorKind::Unavailable) => {
                "ensure_maintenance_receipts_and_recovery_artifacts_are_readable"
            }
            (Self::ReceiptReconciliation, _) => {
                "reconcile_unresolved_maintenance_receipts_and_recovery_evidence_offline"
            }
            (Self::TargetRecoveryInspection, StorageErrorKind::CorruptData) => {
                "ensure_database_path_is_a_regular_file_and_restore_from_verified_backup"
            }
            (Self::TargetRecoveryInspection, StorageErrorKind::Unavailable) => {
                "ensure_database_path_and_parent_directory_are_accessible_by_server_uid"
            }
            (Self::TargetRecoveryInspection, _) => {
                "verify_configured_database_path_and_recovery_state"
            }
        }
    }
}

pub(crate) enum DaemonError {
    Logging(crate::operational_logging::LoggingStartError),
    Replication(riffdb_service::ReplicationFailure),
    Config(ServerConfigError),
    Runtime(io::Error),
    ProcessClock(ServerProcessClockError),
    DigestKeys,
    StartupClock(AuthorizationClockError),
    StartupInventory(StorageValueError),
    GrpcConfiguration,
    Listener(io::Error),
    TlsConfiguration,
    /// An auto-issued leaf exists but its CA certificate and key do not.
    TlsAutoIssueCaMissing,
    TlsMaterial,
    TlsMaterialPermissions,
    LocalSocketConfiguration,
    LocalSocketPermissions,
    LocalSocketOccupied,
    #[cfg(not(unix))]
    LocalSocketUnsupported,
    McpDependencies,
    McpStart(HostedMcpStartError),
    McpStop(HostedMcpStopError),
    HttpStart(HostedHttpStartError),
    HttpStop(HostedHttpStopError),
    Startup(RedbStartupError),
    MaintenanceStorage(StorageError),
    MaintenanceStorageStartup {
        source: StorageError,
        database_alias: Option<DatabaseAlias>,
        origin: MaintenanceStartupOrigin,
    },
    MaintenanceDriver,
    /// The store holds an `Activating` cutover this node may not commit
    /// itself; it serves nothing until `C` arrives (`ADR-0380` decision 16).
    UnheldCutoverAwaitingDesignee,
    /// The store holds an `Activating` cutover beside an unretired promotion,
    /// whose reconciliation would open the predecessor before the cutover is
    /// resolved (`ADR-0380` decision 16); the node refuses to start.
    ActivatingCutoverBesideUnretiredPromotion,
    RecoveryHostStart(RecoveryHostStartError),
    RecoveryHostShutdown(RecoveryHostShutdownError),
    RestoreRetryHostStart(RestoreRetryHostStartError),
    RestoreRetryHostShutdown(RestoreRetryHostShutdownError),
    BuildInfo,
    GraphBuild(ProductionGraphBuildError),
    Readiness(io::Error),
    ShutdownReader(io::Error),
    ShutdownSignal(io::Error),
    ShutdownReaderPanicked,
    ShutdownInput,
    NotificationShutdown,
    RuntimeStopped,
    TransportEnded,
    McpTransportEnded,
    HttpTransportEnded,
    Transport,
    TransportTask,
    TransportDrainTimeout,
    GraphShutdown(ProductionGraphShutdownError),
}

impl DaemonError {
    /// Stable, non-secret lifecycle failure kind for process-boundary diagnostics.
    #[must_use]
    pub(crate) const fn kind(&self) -> &'static str {
        match self {
            Self::Logging(_) => "logging_initialization",
            Self::Replication(riffdb_service::ReplicationFailure::AuthorizationDenied) => {
                "replication_authorization"
            }
            Self::Replication(riffdb_service::ReplicationFailure::Source(_)) => {
                "replication_source"
            }
            Self::Replication(riffdb_service::ReplicationFailure::Unavailable) => {
                "replication_unavailable"
            }
            Self::Replication(riffdb_service::ReplicationFailure::NotMember) => {
                "replication_not_member"
            }
            Self::Replication(riffdb_service::ReplicationFailure::NotDesignee(_)) => {
                "replication_not_designee"
            }
            Self::Replication(riffdb_service::ReplicationFailure::BootstrapNotPermitted) => {
                "replication_bootstrap_not_permitted"
            }
            Self::Replication(riffdb_service::ReplicationFailure::BehindForkAnchor) => {
                "replication_behind_fork_anchor"
            }
            Self::Replication(riffdb_service::ReplicationFailure::TruncateSuffix) => {
                "replication_truncate_suffix"
            }
            Self::Replication(riffdb_service::ReplicationFailure::HistoryDiverged) => {
                "replication_history_diverged"
            }
            Self::Config(_) => "config",
            Self::Runtime(_) => "runtime",
            Self::ProcessClock(_) => "process_clock",
            Self::DigestKeys => "digest_keys",
            Self::StartupClock(_) => "startup_clock",
            Self::StartupInventory(_) => "startup_inventory",
            Self::GrpcConfiguration => "grpc_configuration",
            Self::Listener(_) => "listener",
            Self::TlsConfiguration => "tls_configuration",
            Self::TlsAutoIssueCaMissing => "tls_auto_issue_ca_missing",
            Self::TlsMaterial => "tls_material",
            Self::TlsMaterialPermissions => "tls_material_permissions",
            Self::LocalSocketConfiguration => "local_socket_configuration",
            Self::LocalSocketPermissions => "local_socket_permissions",
            Self::LocalSocketOccupied => "local_socket_occupied",
            #[cfg(not(unix))]
            Self::LocalSocketUnsupported => "local_socket_unsupported",
            Self::McpDependencies => "mcp_dependencies",
            Self::McpStart(_) => "mcp_start",
            Self::McpStop(_) => "mcp_stop",
            Self::HttpStart(_) => "http_start",
            Self::HttpStop(_) => "http_stop",
            Self::Startup(_) => "startup",
            Self::MaintenanceStorage(_) | Self::MaintenanceStorageStartup { .. } => {
                "maintenance_storage"
            }
            Self::MaintenanceDriver => "maintenance_driver",
            Self::UnheldCutoverAwaitingDesignee => "unheld_cutover_awaiting_designee",
            Self::ActivatingCutoverBesideUnretiredPromotion => {
                "activating_cutover_beside_unretired_promotion"
            }
            Self::RecoveryHostStart(_) => "recovery_host_start",
            Self::RecoveryHostShutdown(_) => "recovery_host_shutdown",
            Self::RestoreRetryHostStart(_) => "restore_retry_host_start",
            Self::RestoreRetryHostShutdown(_) => "restore_retry_host_shutdown",
            Self::BuildInfo => "build_info",
            Self::GraphBuild(_) => "graph_build",
            Self::Readiness(_) => "readiness",
            Self::ShutdownReader(_) => "shutdown_reader",
            Self::ShutdownSignal(_) => "shutdown_signal",
            Self::ShutdownReaderPanicked => "shutdown_reader_panicked",
            Self::ShutdownInput => "shutdown_input",
            Self::NotificationShutdown => "notification_shutdown",
            Self::RuntimeStopped => "runtime_stopped",
            Self::TransportEnded => "transport_ended",
            Self::McpTransportEnded => "mcp_transport_ended",
            Self::HttpTransportEnded => "http_transport_ended",
            Self::Transport => "transport",
            Self::TransportTask => "transport_task",
            Self::TransportDrainTimeout => "transport_drain_timeout",
            Self::GraphShutdown(_) => "graph_shutdown",
        }
    }

    #[must_use]
    pub(crate) const fn maintenance_startup(
        source: StorageError,
        origin: MaintenanceStartupOrigin,
    ) -> Self {
        Self::MaintenanceStorageStartup {
            source,
            database_alias: None,
            origin,
        }
    }

    #[must_use]
    pub(crate) fn with_database_backup_root(self, database_alias: DatabaseAlias) -> Self {
        match self {
            Self::MaintenanceStorage(source) => Self::MaintenanceStorageStartup {
                source,
                database_alias: Some(database_alias),
                origin: MaintenanceStartupOrigin::BackupRootDirectory,
            },
            Self::MaintenanceStorageStartup {
                source,
                database_alias: _,
                origin,
            } => Self::MaintenanceStorageStartup {
                source,
                database_alias: Some(database_alias),
                origin,
            },
            other => other,
        }
    }
}

impl fmt::Debug for DaemonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DaemonError(kind={})", self.kind())
    }
}

impl fmt::Display for DaemonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "riffdbd process lifecycle failed kind={}",
            self.kind()
        )
    }
}

impl Error for DaemonError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Replication(_) => None,
            Self::Config(source) => Some(source),
            Self::Runtime(source)
            | Self::Listener(source)
            | Self::Readiness(source)
            | Self::ShutdownReader(source)
            | Self::ShutdownSignal(source) => Some(source),
            Self::ProcessClock(source) => Some(source),
            Self::McpStart(source) => Some(source),
            Self::McpStop(source) => Some(source),
            Self::HttpStart(source) => Some(source),
            Self::HttpStop(source) => Some(source),
            Self::StartupClock(source) => Some(source),
            Self::StartupInventory(source) => Some(source),
            Self::Startup(source) => Some(source),
            Self::MaintenanceStorage(source) | Self::MaintenanceStorageStartup { source, .. } => {
                Some(source)
            }
            Self::RecoveryHostStart(source) => Some(source),
            Self::RecoveryHostShutdown(source) => Some(source),
            Self::RestoreRetryHostStart(source) => Some(source),
            Self::RestoreRetryHostShutdown(source) => Some(source),
            Self::GraphBuild(source) => Some(source),
            Self::GraphShutdown(source) => Some(source),
            #[cfg(not(unix))]
            Self::LocalSocketUnsupported => None,
            Self::Logging(source) => Some(source),
            Self::DigestKeys
            | Self::GrpcConfiguration
            | Self::TlsConfiguration
            | Self::TlsAutoIssueCaMissing
            | Self::TlsMaterial
            | Self::TlsMaterialPermissions
            | Self::LocalSocketConfiguration
            | Self::LocalSocketPermissions
            | Self::LocalSocketOccupied
            | Self::McpDependencies
            | Self::BuildInfo
            | Self::MaintenanceDriver
            | Self::UnheldCutoverAwaitingDesignee
            | Self::ActivatingCutoverBesideUnretiredPromotion
            | Self::ShutdownReaderPanicked
            | Self::ShutdownInput
            | Self::NotificationShutdown
            | Self::RuntimeStopped
            | Self::TransportEnded
            | Self::McpTransportEnded
            | Self::HttpTransportEnded
            | Self::Transport
            | Self::TransportTask
            | Self::TransportDrainTimeout => None,
        }
    }
}

#[cfg(test)]
impl MultiDatabaseGraph {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_primary_for_test(
        alias: DatabaseAlias,
        graph: RunningProductionGraph,
        lifecycle: Arc<ProductionLifecycleRoute>,
        routing: RuntimeRoutingState,
        maintenance_lifecycle: Arc<MaintenanceLifecycle>,
        maintenance: MaintenanceController,
        maintenance_receiver: tokio::sync::mpsc::Receiver<MaintenanceTrigger>,
        hibernatable: Arc<crate::hibernation::HibernatableDatabaseRoute>,
        idle_hibernate: Option<Duration>,
    ) -> Self {
        Self {
            alias,
            graph: Some(graph),
            follower: None,
            lifecycle,
            routing,
            maintenance_lifecycle,
            maintenance: Some(maintenance),
            maintenance_receiver: Some(maintenance_receiver),
            generation: 0,
            _promotion: None,
            promotion_receiver: None,
            _demotion: None,
            demotion_receiver: None,
            hibernatable: Some(hibernatable),
            cutover_route: None,
            idle_hibernate,
            deprovisioned: false,
        }
    }
}

#[cfg(test)]
pub(crate) fn assert_archive_recovery_restart_for_test(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    reconciliation: &RedbMaintenanceReconciliation,
    published: bool,
) {
    match initial_database_action(storage, reconciliation, true)
        .unwrap_or_else(|_| panic!("archive recovery route"))
    {
        InitialDatabaseAction::ResumeRecovery(riffdb_service::OfflineRestoreRequest::Archived(
            _,
        )) => assert!(published),
        InitialDatabaseAction::AwaitRecoveryCredential(ResumableMaintenanceReceipt::Archive(_)) => {
            assert!(!published)
        }
        _ => panic!("archive recovery must retain its request domain"),
    }
}

#[cfg(test)]
pub(crate) fn archive_restart_request_for_test(
    storage: &mut impl riffdb_storage_redb::SourceMaintenanceAccessV1,
    reconciliation: &RedbMaintenanceReconciliation,
) -> MaintenanceDriverRequest {
    match initial_database_action(storage, reconciliation, true).expect("restart classification") {
        InitialDatabaseAction::ResumeCurrent {
            receipt: ResumableMaintenanceReceipt::Archive(receipt),
            request,
            validate_current_source: false,
        } => {
            assert_eq!(request.operation_id(), receipt.operation_id());
            request
        }
        _ => panic!("published archive must resume through its receipt-bound driver"),
    }
}

#[cfg(test)]
#[cfg(unix)]
#[path = "replication_transport_tests.rs"]
mod replication_transport_tests;

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use riffdb_client_rust::{CallMetadata, RiffDbClient};
    use riffdb_proto::v1;
    use tonic::transport::Endpoint;

    use super::*;

    #[test]
    // req: REP-007, AFC-007
    fn source_less_archive_receipt_without_selection_refuses_startup() {
        use riffdb_storage_api::{
            OfflineArchiveReceiptPersistencePort, OfflineMaintenanceAdmissionV1,
            OfflineMaintenanceReceiptV3,
        };
        use riffdb_types::{
            ActorId, ActorKind, ArchiveNameV1, ArchiveRestoreStopV1, BackupNameV1, CapabilityId,
            OfflineMaintenanceOperationId, OfflineMaintenanceReplacementConfirmation,
            archive_restore_input_hash,
        };
        let root = tempfile::TempDir::new().unwrap();
        let target = root.path().join("db.redb");
        let backups = root.path().join("backups");
        let (mut store, _) = RedbMaintenanceStorage::open(&target, &backups).unwrap();
        let backup = BackupNameV1::new("before").unwrap();
        let archive = ArchiveNameV1::new("daily").unwrap();
        let stop = ArchiveRestoreStopV1::LastArchived;
        let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
        let receipt = OfflineMaintenanceReceiptV3::accepted_archive_restore(
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [3; 10])
                .unwrap(),
            backup.clone(),
            archive.clone(),
            stop,
            archive_restore_input_hash(&backup, &archive, stop, confirmation),
            confirmation,
            OfflineMaintenanceAdmissionV1::new(
                ActorId::new("operator").unwrap(),
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(1000, [4; 10]).unwrap(),
                None,
            ),
            None,
        )
        .unwrap();
        store.create_or_read_archive_receipt(&receipt).unwrap();
        drop(store);
        let (mut store, reconciliation) = RedbMaintenanceStorage::open(&target, &backups).unwrap();
        for target_requires_recovery in [false, true] {
            assert!(matches!(
                initial_database_action(&mut store, &reconciliation, target_requires_recovery),
                Err(DaemonError::MaintenanceDriver)
            ));
        }
    }

    #[test]
    // req: REP-007, AFC-007
    fn archive_restore_restart_routes_current_source_to_exact_credential_retry() {
        use riffdb_storage_api::{
            OfflineArchiveReceiptPersistencePort, OfflineMaintenanceAdmissionV1,
            OfflineMaintenanceReceiptV3,
        };
        use riffdb_types::{
            ActorId, ActorKind, ArchiveNameV1, ArchiveRestoreStopV1, BackupNameV1, CapabilityId,
            OfflineMaintenanceOperationId, OfflineMaintenanceReplacementConfirmation,
            archive_restore_input_hash,
        };
        let root = tempfile::TempDir::new().unwrap();
        let target = root.path().join("db.redb");
        let backups = root.path().join("backups");
        let (mut store, _) = RedbMaintenanceStorage::open(&target, &backups).unwrap();
        let backup = BackupNameV1::new("before").unwrap();
        let archive = ArchiveNameV1::new("daily").unwrap();
        let stop = ArchiveRestoreStopV1::LastArchived;
        let confirmation = OfflineMaintenanceReplacementConfirmation::NotProvided;
        let mut receipt = OfflineMaintenanceReceiptV3::accepted_archive_restore(
            OfflineMaintenanceOperationId::from_unix_milliseconds_and_random(1000, [3; 10])
                .unwrap(),
            backup.clone(),
            archive.clone(),
            stop,
            archive_restore_input_hash(&backup, &archive, stop, confirmation),
            confirmation,
            OfflineMaintenanceAdmissionV1::new(
                ActorId::new("operator").unwrap(),
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(1000, [4; 10]).unwrap(),
                None,
            ),
            Some(
                riffdb_types::DatabaseId::from_unix_milliseconds_and_random(1000, [5; 10]).unwrap(),
            ),
        )
        .unwrap();
        store.create_or_read_archive_receipt(&receipt).unwrap();
        for phase in [
            OfflineMaintenanceReceiptPhaseV1::Accepted,
            OfflineMaintenanceReceiptPhaseV1::Draining,
            OfflineMaintenanceReceiptPhaseV1::Offline,
        ] {
            if phase != receipt.current_phase() {
                receipt
                    .advance(
                        riffdb_storage_api::OfflineMaintenanceReceiptTransitionV1::phase(phase),
                    )
                    .unwrap();
                store.replace_archive_receipt(&receipt).unwrap();
            }
            drop(store);
            let (reopened, reconciliation) =
                RedbMaintenanceStorage::open(&target, &backups).unwrap();
            store = reopened;
            assert!(matches!(
                initial_database_action(&mut store, &reconciliation, false),
                Ok(InitialDatabaseAction::AwaitRestoreCredential(retry))
                    if retry.operation_id() == receipt.operation_id() && retry.input_hash() == receipt.input_hash()
            ));
            assert!(matches!(
                initial_database_action(&mut store, &reconciliation, true),
                Ok(InitialDatabaseAction::AwaitRecoveryCredential(retry)) if retry.operation_id() == receipt.operation_id() && retry.input_hash() == receipt.input_hash()
            ));
            assert_eq!(
                store
                    .read_archive_receipt(receipt.operation_id())
                    .unwrap()
                    .unwrap(),
                receipt
            );
        }
    }

    // req: REC-001, END-008
    #[cfg(feature = "test-fixtures")]
    #[test]
    fn fixture_failure_evidence_exposes_only_the_closed_daemon_kind() {
        let error = DaemonError::Listener(std::io::Error::other(
            "sensitive child source must stay private",
        ));
        let evidence = test_failure_evidence(&error);
        assert_eq!(evidence, "riffdbd-test-failure-v1\tkind=listener");
        assert!(!evidence.contains("sensitive"));
        assert!(evidence.len() <= 64);
    }

    #[test]
    fn shutdown_command_is_exact_and_bounded() {
        assert_eq!(
            read_shutdown_command(&mut Cursor::new(b"shutdown\n")),
            Ok(ShutdownInput::Command)
        );
        assert_eq!(
            read_shutdown_command(&mut Cursor::new(b"")),
            Ok(ShutdownInput::Eof)
        );
        for invalid in [
            b"shutdown".as_slice(),
            b"shutdown\r".as_slice(),
            b"stop-now\n".as_slice(),
        ] {
            assert_eq!(
                read_shutdown_command(&mut Cursor::new(invalid)),
                Err(ShutdownCommandError)
            );
        }
    }

    #[test]
    fn write_completion_and_dispatch_shutdown_lines_remain_byte_identical() {
        let groups = [0_u64; riffdb_observability::MAX_WRITE_GROUP_SIZE];
        let counts = groups
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let write_line = format!("riffdb-write-completion-groups-v1\t{counts}");
        assert_eq!(
            write_line,
            format!(
                "riffdb-write-completion-groups-v1\t{}",
                vec!["0"; riffdb_observability::MAX_WRITE_GROUP_SIZE].join(",")
            )
        );

        let reasons = [0_u64; riffdb_observability::COMMAND_GROUP_DISPATCH_REASON_COUNT];
        let reasons = reasons
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let dispatch_line = format!("riffdb-dispatch-reasons-v1\t{reasons}");
        assert_eq!(dispatch_line, "riffdb-dispatch-reasons-v1\t0,0,0,0");

        let source = include_str!("daemon.rs");
        assert!(
            source.contains(
                "let _ = writeln!(stdout, \"riffdb-write-completion-groups-v1\\t{counts}\");"
            ),
            "write-completion groups line format is frozen"
        );
        assert!(
            source
                .contains("let _ = writeln!(stdout, \"riffdb-dispatch-reasons-v1\\t{reasons}\");"),
            "dispatch-reasons line format is frozen"
        );
        assert!(
            source.contains("riffdb_observability::format_read_stages_v1_line(&read_stages)"),
            "read stages line is emitted beside the frozen write/dispatch lines"
        );
        assert!(
            source.contains("riffdb_observability::format_command_stages_v1_line(&command_stages)"),
            "command stages line is emitted beside the frozen write/dispatch lines"
        );
    }

    #[test]
    fn incomplete_maintenance_selector_is_phase_and_evidence_exact() {
        use IncompleteMaintenanceDecision::{
            AwaitCurrentCredential, AwaitRecoveryCredential, FailClosed, ResumeCreate,
            ResumePublishedCurrentRestore, ResumePublishedRecoveryRestore,
        };
        use OfflineMaintenanceOperationKind::{CreateBackup, RestoreBackup};
        use OfflineMaintenanceReceiptPhaseV1::{
            Accepted, ArtifactPublished, Draining, FailedClosed, Offline, Succeeded, Validating,
        };

        type Shape = (
            OfflineMaintenanceOperationKind,
            bool,
            OfflineMaintenanceReceiptPhaseV1,
            bool,
            bool,
            bool,
            bool,
            bool,
        );
        let mut allowed: Vec<(Shape, IncompleteMaintenanceDecision)> = Vec::new();
        for phase in [Accepted, Draining] {
            allowed.push((
                (CreateBackup, true, phase, false, false, false, false, false),
                ResumeCreate,
            ));
            allowed.push((
                (RestoreBackup, true, phase, true, false, false, false, false),
                AwaitCurrentCredential,
            ));
        }
        for (named, manifest) in [(false, false), (true, false), (true, true)] {
            allowed.push((
                (
                    CreateBackup,
                    true,
                    Offline,
                    named,
                    false,
                    false,
                    false,
                    manifest,
                ),
                ResumeCreate,
            ));
        }
        for phase in [ArtifactPublished, Validating] {
            allowed.push((
                (CreateBackup, true, phase, true, false, false, false, true),
                ResumeCreate,
            ));
            allowed.push((
                (RestoreBackup, true, phase, true, true, true, true, true),
                ResumePublishedCurrentRestore,
            ));
            allowed.push((
                (RestoreBackup, false, phase, true, true, true, true, true),
                ResumePublishedRecoveryRestore,
            ));
        }
        for staged in [false, true] {
            for has_identity in [false, true] {
                allowed.push((
                    (
                        RestoreBackup,
                        true,
                        Offline,
                        true,
                        staged,
                        false,
                        has_identity,
                        has_identity,
                    ),
                    AwaitCurrentCredential,
                ));
            }
        }
        allowed.push((
            (RestoreBackup, true, Offline, true, true, true, true, true),
            ResumePublishedCurrentRestore,
        ));
        allowed.push((
            (
                RestoreBackup,
                false,
                Accepted,
                true,
                true,
                false,
                false,
                false,
            ),
            AwaitRecoveryCredential,
        ));
        for has_identity in [false, true] {
            allowed.push((
                (
                    RestoreBackup,
                    false,
                    Offline,
                    true,
                    true,
                    false,
                    has_identity,
                    has_identity,
                ),
                AwaitRecoveryCredential,
            ));
        }
        allowed.push((
            (RestoreBackup, false, Offline, true, true, true, true, true),
            ResumePublishedRecoveryRestore,
        ));

        for kind in [CreateBackup, RestoreBackup] {
            for source in [false, true] {
                for phase in [
                    Accepted,
                    Draining,
                    Offline,
                    ArtifactPublished,
                    Validating,
                    Succeeded,
                    FailedClosed,
                ] {
                    for named in [false, true] {
                        for staged in [false, true] {
                            for target in [false, true] {
                                for staged_id in [false, true] {
                                    for manifest in [false, true] {
                                        let shape = (
                                            kind, source, phase, named, staged, target, staged_id,
                                            manifest,
                                        );
                                        let expected = allowed
                                            .iter()
                                            .find_map(|(candidate, decision)| {
                                                (*candidate == shape).then_some(*decision)
                                            })
                                            .unwrap_or(FailClosed);
                                        assert_eq!(
                                            decide_incomplete_shape(IncompleteMaintenanceShape {
                                                kind,
                                                has_source_database: source,
                                                phase,
                                                named,
                                                staged,
                                                target,
                                                has_staged_database_id: staged_id,
                                                has_manifest_identity: manifest,
                                            }),
                                            expected,
                                            "unexpected decision for {shape:?}"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn production_listener_precedes_the_blocking_startup_proof() {
        let source = include_str!("daemon.rs");
        let production = source
            .split_once("#[cfg(test)]")
            .expect("daemon architecture boundary")
            .0;
        let listener = production.find("HostedGrpc::bind(").expect("listener bind");
        let startup = production
            .find("open_redb_startup_with_extent_profile(")
            .expect("startup proof");
        let readiness = production.find("publish_readiness(").expect("readiness");
        assert!(listener < startup);
        assert!(startup < readiness);
    }

    #[test]
    fn multi_database_failures_quarantine_only_the_selected_generation() {
        let source = include_str!("daemon.rs");
        let production = source
            .split_once("#[cfg(test)]")
            .expect("daemon architecture boundary")
            .0;
        let supervisor = production
            .split_once("let stop = loop {")
            .and_then(|(_, tail)| tail.split_once("drop(shutdown_thread);"))
            .map(|(body, _)| body)
            .expect("multi-database ready supervisor");

        assert_eq!(
            supervisor
                .matches("quarantine_multi_database_generation(")
                .count(),
            8,
            "runtime, maintenance-channel, promotion, demotion, online-migration, and replacement failures remain database-local"
        );
        assert!(
            supervisor.contains("let replacement = replace_multi_database_generation("),
            "maintenance replacement must be classified before the process supervisor decides"
        );

        let quarantine = production
            .split_once("async fn quarantine_multi_database_generation(")
            .and_then(|(_, tail)| tail.split_once("async fn await_multi_restore_retry("))
            .map(|(body, _)| body)
            .expect("database-local quarantine");
        for required in [
            "generation.lifecycle.stop();",
            "routes\n        .replace(&generation.alias, offline_route)",
            ".suspend(&generation.alias)",
            "generation.graph.take()",
        ] {
            assert!(
                quarantine.contains(required),
                "quarantine omitted required isolation step: {required}"
            );
        }
    }

    #[test]
    fn production_grpc_accepts_connections_with_nagle_disabled() {
        let source = include_str!("daemon.rs");
        let production = source
            .split_once("#[cfg(test)]")
            .expect("daemon architecture boundary")
            .0;
        let hosted = production
            .split_once("impl HostedGrpc {")
            .and_then(|(_, tail)| tail.split_once("const fn endpoint"))
            .map(|(body, _)| body)
            .expect("hosted gRPC construction");

        assert!(hosted.contains(".with_nodelay(Some(true))"));
    }

    #[test]
    fn interrupted_current_restore_uses_the_narrow_host_until_database_close() {
        let source = include_str!("daemon.rs");
        let production = source
            .split_once("#[cfg(test)]")
            .expect("daemon architecture boundary")
            .0;
        let startup_arm = production
            .split_once("InitialDatabaseAction::AwaitRestoreCredential(receipt) =>")
            .and_then(|(_, tail)| {
                tail.split_once("InitialDatabaseAction::AwaitRecoveryCredential(receipt)")
            })
            .map(|(body, _)| body)
            .expect("current restore-retry startup arm");
        assert!(startup_arm.contains("run_restore_retry_until_ready("));
        for forbidden in [
            "ProductionGraphBuilder",
            "RunningCommandCoordinator",
            "RunningProjectionWorker",
            "HostedMcp::bind",
            "recover_outbox",
        ] {
            assert!(
                !startup_arm.contains(forbidden),
                "startup retry arm constructed forbidden authority {forbidden}"
            );
        }

        let retry = production
            .split_once("async fn run_restore_retry_until_ready(")
            .and_then(|(_, tail)| tail.split_once("async fn run_recovery_until_ready("))
            .map(|(body, _)| body)
            .expect("restore-retry supervisor");
        let host = retry
            .find("RunningRestoreRetryHost::start(")
            .expect("narrow host start");
        let trigger = retry
            .find("MaintenanceTrigger::RestoreBackup")
            .expect("exact restore trigger");
        let transport = retry
            .rfind("transport.drain_after_signal().await?")
            .expect("transport drain before database close");
        let host_shutdown = retry
            .rfind(".shutdown()")
            .expect("retry host and database close");
        let driver = retry
            .find("run_offline_maintenance(")
            .expect("offline restore driver");
        let fresh_generation = retry
            .find("start_generation(")
            .expect("fresh complete graph after restore");
        assert!(host < trigger);
        assert!(trigger < transport);
        assert!(transport < host_shutdown);
        assert!(host_shutdown < driver);
        assert!(driver < fresh_generation);
        assert!(!retry.contains("ProductionGraphBuilder"));
        assert!(!retry.contains("HostedMcp::bind"));
    }

    #[test]
    fn restore_retry_resumption_carries_the_target_fence_past_the_narrow_host() {
        // The narrow host consumes the validated startup and drops its retained
        // metadata, so both retry supervisors must read the target's history
        // incarnation before the handoff and hand it to the restore driver.
        let source = include_str!("daemon.rs");
        let production = source
            .split_once("#[cfg(test)]")
            .expect("daemon architecture boundary")
            .0;
        for (supervisor, next) in [
            (
                "async fn await_multi_restore_retry(",
                "async fn await_multi_recovery(",
            ),
            (
                "async fn run_restore_retry_until_ready(",
                "async fn run_recovery_until_ready(",
            ),
        ] {
            let body = production
                .split_once(supervisor)
                .and_then(|(_, tail)| tail.split_once(next))
                .map(|(body, _)| body)
                .unwrap_or_else(|| panic!("{supervisor} body"));
            let capture = body
                .find("startup.retained_metadata().history_incarnation()")
                .unwrap_or_else(|| panic!("{supervisor} must capture the target fence"));
            let handoff = body
                .find("RunningRestoreRetryHost::start(")
                .unwrap_or_else(|| panic!("{supervisor} narrow host start"));
            let dependencies = body
                .find("maintenance_driver_dependencies(")
                .unwrap_or_else(|| panic!("{supervisor} driver dependencies"));
            assert!(
                capture < handoff,
                "{supervisor} must read the fence before surrendering the startup"
            );
            assert!(handoff < dependencies);
            let arguments = body[dependencies..]
                .split_once(")?;")
                .map(|(head, _)| head)
                .unwrap_or_else(|| panic!("{supervisor} dependency arguments"));
            assert!(
                arguments.contains("retained_target_history_incarnation,"),
                "{supervisor} must pass the captured fence to the restore driver"
            );
        }
    }

    #[test]
    fn only_a_transport_drain_timeout_withholds_lower_graph_teardown() {
        assert!(!transport_is_terminal(&Err(
            DaemonError::TransportDrainTimeout
        )));
        assert!(transport_is_terminal(&Ok(())));
        assert!(transport_is_terminal(&Err(DaemonError::Transport)));
        assert!(transport_is_terminal(&Err(DaemonError::TransportTask)));

        let source = include_str!("daemon.rs");
        let production = source
            .split_once("#[cfg(test)]")
            .expect("daemon architecture boundary")
            .0;
        let early = production
            .split_once("if transport.is_finished()")
            .and_then(|(_, tail)| tail.split_once("if let Err(source) = publish_readiness"))
            .map(|(body, _)| body)
            .expect("early terminal transport branch");
        assert!(
            early
                .find("transport.completed().await")
                .expect("terminal wait")
                < early.find("graph.shutdown().await").expect("graph drain")
        );
        assert!(
            early.find("graph.shutdown().await").expect("graph drain")
                < early.rfind("return Err(").expect("terminal result")
        );

        let ready = production
            .split_once("async fn supervise_ready_process(")
            .and_then(|(_, tail)| tail.split_once("fn publish_readiness("))
            .map(|(body, _)| body)
            .expect("ready process supervisor");
        assert!(
            ready
                .find("transport_is_terminal(&transport_result)")
                .expect("terminal classification")
                < ready
                    .find("graph.shutdown_with_stage_evidence().await")
                    .expect("graph drain")
        );
        assert!(
            ready
                .find("graph.shutdown_with_stage_evidence().await")
                .expect("graph drain")
                < ready.rfind("transport_result?;").expect("transport result")
        );
        assert!(
            ready.rfind("transport_result?;").expect("transport result")
                < ready.rfind("\n    trigger_result").expect("trigger result")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bound_listener_serves_only_initializing_health_before_validation() {
        let (initializing, _activator, issuer) = RiffDbService::begin_initialization();
        let lifecycle = Arc::new(ProductionLifecycleRoute::new(
            initializing,
            issuer,
            RuntimeRoutingState::new(),
        ));
        let route: Arc<dyn GrpcLifecycleRoute> = lifecycle.clone();
        let application = GrpcApplication::new(
            route,
            GrpcRequestLimits::new(REQUEST_DURATION_LIMIT).expect("fixed request limit"),
        );
        let mut transport = HostedGrpc::bind(
            ApplicationListenerConfig::LoopbackCleartext(
                LoopbackCleartextListener::new("127.0.0.1:0".parse().expect("loopback address"))
                    .expect("loopback listener"),
            ),
            &application,
        )
        .expect("bound initializing listener");
        let endpoint = Endpoint::from_shared(format!(
            "http://{}",
            transport.tcp_address().expect("TCP listener")
        ))
        .expect("loopback endpoint");
        let mut client = RiffDbClient::connect(endpoint)
            .await
            .expect("connect to initializing listener");

        let response = client
            .health(
                v1::HealthRequest { request_id: None },
                &CallMetadata::default(),
            )
            .await
            .expect("restricted initializing Health");
        let Some(v1::health_response::Result::PreBootstrap(report)) = response.result else {
            panic!("initializing listener returned authenticated Health");
        };
        assert_eq!(
            report.lifecycle,
            v1::PreBootstrapLifecycle::Unspecified as i32
        );
        assert!(report.liveness);
        assert!(!report.readiness);
        assert!(response.database_alias.is_empty());
        assert!(response.authentication_audience.is_empty());

        lifecycle.stop();
        drop(client);
        transport
            .drain_after_signal()
            .await
            .expect("initializing transport drains");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn protected_local_socket_is_published_exactly_and_removed_by_its_owner() {
        // MAX_LOCAL_SOCKET_PATH_BYTES (100) bounds the whole socket path, so
        // the scope keeps a short basename by construction (`riffdb-sock-`
        // plus tempfile's suffix); an unusually long TMPDIR can still exceed
        // the limit, which is the config contract under test, not an
        // artifact of this scope. The scope removes the directory on drop —
        // pass, fail, or panic — while the trailing `fs::remove_dir`
        // assertion below still proves the listener left it empty.
        let scope =
            tempfile::TempDir::with_prefix("riffdb-sock-").expect("create socket directory");
        let root = scope.path().to_path_buf();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))
            .expect("protect socket directory");
        let socket_path = root.join("s");

        let (initializing, _activator, issuer) = RiffDbService::begin_initialization();
        let lifecycle = Arc::new(ProductionLifecycleRoute::new(
            initializing,
            issuer,
            RuntimeRoutingState::new(),
        ));
        let route: Arc<dyn GrpcLifecycleRoute> = lifecycle;
        let application = GrpcApplication::new(
            route,
            GrpcRequestLimits::new(REQUEST_DURATION_LIMIT).expect("fixed request limit"),
        );
        let listener = LocalSocketListenerConfig::new(
            socket_path.clone(),
            riffdb_config::LocalSocketAccess::OwnerOnly,
            ListenerBounds::alpha_default(),
        )
        .expect("local socket config");
        let mut transport = HostedGrpc::bind(
            ApplicationListenerConfig::LocalSocket(listener),
            &application,
        )
        .expect("bind protected local socket");

        let metadata = fs::symlink_metadata(&socket_path).expect("published socket");
        assert!(metadata.file_type().is_socket());
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
        assert!(matches!(
            transport.endpoint(),
            HostedGrpcEndpoint::LocalSocket
        ));

        transport
            .drain_after_signal()
            .await
            .expect("drain local socket");
        drop(transport);
        assert!(!socket_path.exists());
        fs::remove_dir(&root).expect("remove empty socket directory");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn direct_tls_accepts_verified_peer_and_rejects_cleartext_and_wrong_name() {
        use std::num::NonZeroU32;

        use riffdb_config::{
            CanonicalHttpsEndpoint, DirectTlsListenerConfig, ProtectedFilePath, ServerTlsFiles,
            TlsClientConfig, TlsServerIdentity,
        };

        // Whole-directory scope removed on drop — pass, fail, or panic; the
        // trailing remove_file/remove_dir assertions still prove the test
        // created exactly the files it removed.
        let scope = tempfile::TempDir::with_prefix("riffdb-direct-tls-test-")
            .expect("create TLS test directory");
        let root = scope.path().to_path_buf();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))
            .expect("protect TLS test directory");
        let certificate = root.join("server.pem");
        let private_key = root.join("server.key");
        let trust_root = root.join("ca.pem");
        fs::write(
            &certificate,
            include_bytes!("../tests/fixtures/localhost-cert.pem"),
        )
        .expect("write test certificate");
        fs::write(
            &private_key,
            include_bytes!("../tests/fixtures/localhost-key.pem"),
        )
        .expect("write test private key");
        fs::write(&trust_root, include_bytes!("../tests/fixtures/test-ca.pem"))
            .expect("write test trust root");
        fs::set_permissions(&certificate, fs::Permissions::from_mode(0o444))
            .expect("protect test certificate");
        fs::set_permissions(&private_key, fs::Permissions::from_mode(0o600))
            .expect("protect test private key");
        fs::set_permissions(&trust_root, fs::Permissions::from_mode(0o444))
            .expect("protect test trust root");

        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve test port");
        let port = probe.local_addr().expect("test address").port();
        drop(probe);
        let public_endpoint = CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.1:{port}"))
            .expect("public endpoint");
        let server_files = ServerTlsFiles::new(
            ProtectedFilePath::new(certificate.clone()).expect("certificate path"),
            ProtectedFilePath::new(private_key.clone()).expect("private-key path"),
        )
        .expect("server files");
        let listener = DirectTlsListenerConfig::new(
            format!("0.0.0.0:{port}").parse().expect("bind address"),
            public_endpoint.clone(),
            server_files,
            ListenerBounds::alpha_default(),
        )
        .expect("direct TLS listener");

        let (initializing, _activator, issuer) = RiffDbService::begin_initialization();
        let lifecycle = Arc::new(ProductionLifecycleRoute::new(
            initializing,
            issuer,
            RuntimeRoutingState::new(),
        ));
        let route: Arc<dyn GrpcLifecycleRoute> = lifecycle.clone();
        let application = GrpcApplication::new(
            route,
            GrpcRequestLimits::new(REQUEST_DURATION_LIMIT).expect("fixed request limit"),
        );
        let mismatched_listener = DirectTlsListenerConfig::new(
            format!("0.0.0.0:{port}").parse().expect("bind address"),
            CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.2:{port}"))
                .expect("mismatched endpoint"),
            ServerTlsFiles::new(
                ProtectedFilePath::new(certificate.clone()).expect("certificate path"),
                ProtectedFilePath::new(private_key.clone()).expect("private-key path"),
            )
            .expect("mismatched server files"),
            ListenerBounds::alpha_default(),
        )
        .expect("mismatched listener shape");
        assert!(matches!(
            HostedGrpc::bind(
                ApplicationListenerConfig::DirectTls(mismatched_listener),
                &application,
            ),
            Err(DaemonError::TlsConfiguration)
        ));
        let pre_bind_probe = std::net::TcpListener::bind(format!("0.0.0.0:{port}"))
            .expect("identity mismatch fails before bind");
        drop(pre_bind_probe);
        let mut transport =
            HostedGrpc::bind(ApplicationListenerConfig::DirectTls(listener), &application)
                .expect("bind direct TLS listener");

        let verified = TlsClientConfig::new(
            public_endpoint,
            ProtectedFilePath::new(trust_root.clone()).expect("trust root path"),
            TlsServerIdentity::parse("127.0.0.1").expect("server identity"),
            Duration::from_secs(5),
            Duration::from_secs(30),
            NonZeroU32::new(1).expect("pool"),
            NonZeroU32::new(64).expect("streams"),
        )
        .expect("verified client config");
        let mut client = RiffDbClient::connect_verified_tls(&verified)
            .await
            .expect("verified TLS connection");
        let health = client
            .health(
                v1::HealthRequest { request_id: None },
                &CallMetadata::default(),
            )
            .await
            .expect("health over verified TLS");
        assert!(matches!(
            health.result,
            Some(v1::health_response::Result::PreBootstrap(_))
        ));

        let wrong_endpoint = CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.2:{port}"))
            .expect("wrong-name endpoint");
        let wrong_name = TlsClientConfig::new(
            wrong_endpoint,
            ProtectedFilePath::new(trust_root.clone()).expect("trust root path"),
            TlsServerIdentity::parse("127.0.0.2").expect("wrong identity"),
            Duration::from_secs(5),
            Duration::from_secs(30),
            NonZeroU32::new(1).expect("pool"),
            NonZeroU32::new(64).expect("streams"),
        )
        .expect("wrong-name client shape remains structurally valid");
        assert!(matches!(
            RiffDbClient::connect_verified_tls(&wrong_name).await,
            Err(riffdb_client_rust::ClientError::Tls(
                riffdb_client_rust::TlsClientFailure::ConnectionOrPeerVerification
            ))
        ));

        let cleartext =
            Endpoint::from_shared(format!("http://127.0.0.1:{port}")).expect("cleartext endpoint");
        match RiffDbClient::connect(cleartext).await {
            Err(_) => {}
            Ok(mut cleartext_client) => assert!(
                cleartext_client
                    .health(
                        v1::HealthRequest { request_id: None },
                        &CallMetadata::default(),
                    )
                    .await
                    .is_err()
            ),
        }

        lifecycle.stop();
        drop(client);
        transport
            .drain_after_signal()
            .await
            .expect("drain direct TLS listener");
        fs::remove_file(certificate).expect("remove certificate");
        fs::remove_file(private_key).expect("remove private key");
        fs::remove_file(trust_root).expect("remove trust root");
        fs::remove_dir(root).expect("remove TLS test directory");
    }

    #[cfg(unix)]
    #[test]
    fn tls_identity_reload_swaps_complete_valid_snapshot_and_retains_last_good_on_failure() {
        use riffdb_config::{
            CanonicalHttpsEndpoint, DirectTlsListenerConfig, ProtectedFilePath, ServerTlsFiles,
        };

        // Whole-directory scope removed on drop — pass, fail, or panic; the
        // trailing remove_file/remove_dir assertions still prove the test
        // created exactly the files it removed.
        let scope = tempfile::TempDir::with_prefix("riffdb-tls-reload-test-")
            .expect("create TLS reload root");
        let root = scope.path().to_path_buf();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("protect root");
        let certificate = root.join("server.pem");
        let private_key = root.join("server.key");
        fs::write(
            &certificate,
            include_bytes!("../tests/fixtures/localhost-cert.pem"),
        )
        .expect("write certificate");
        fs::write(
            &private_key,
            include_bytes!("../tests/fixtures/localhost-key.pem"),
        )
        .expect("write private key");
        fs::set_permissions(&certificate, fs::Permissions::from_mode(0o444))
            .expect("protect certificate");
        fs::set_permissions(&private_key, fs::Permissions::from_mode(0o600))
            .expect("protect private key");
        let listener = DirectTlsListenerConfig::new(
            "127.0.0.1:7443".parse().expect("address"),
            CanonicalHttpsEndpoint::parse("https://127.0.0.1:7443").expect("endpoint"),
            ServerTlsFiles::new(
                ProtectedFilePath::new(certificate.clone()).expect("certificate path"),
                ProtectedFilePath::new(private_key.clone()).expect("private-key path"),
            )
            .expect("TLS files"),
            ListenerBounds::alpha_default(),
        )
        .expect("listener");
        let mut identity = ReloadableTlsIdentity::load(&listener).expect("initial snapshot");
        let initial = identity.snapshot_for_new_handshake();
        assert_eq!(initial.generation, 0);

        let replacement = root.join("server.next.pem");
        fs::write(
            &replacement,
            include_bytes!("../tests/fixtures/localhost-cert.pem"),
        )
        .expect("write replacement");
        fs::set_permissions(&replacement, fs::Permissions::from_mode(0o444))
            .expect("protect replacement");
        fs::rename(&replacement, &certificate).expect("publish replacement atomically");
        let reloaded = identity.snapshot_for_new_handshake();
        assert!(!Arc::ptr_eq(&initial.config, &reloaded.config));
        assert_eq!(reloaded.generation, 1);

        let invalid = root.join("server.invalid.pem");
        fs::write(&invalid, b"not a certificate").expect("write invalid replacement");
        fs::set_permissions(&invalid, fs::Permissions::from_mode(0o444))
            .expect("protect invalid replacement");
        fs::rename(&invalid, &certificate).expect("publish invalid replacement atomically");
        let retained = identity.snapshot_for_new_handshake();
        assert!(Arc::ptr_eq(&reloaded.config, &retained.config));
        assert_eq!(retained.generation, 1);

        fs::remove_file(certificate).expect("remove invalid certificate");
        fs::remove_file(private_key).expect("remove private key");
        fs::remove_dir(root).expect("remove reload root");
    }

    #[tokio::test(start_paused = true)]
    async fn tls_identity_rotation_drains_the_predecessor_on_the_configured_bound() {
        use tokio::io::AsyncReadExt as _;

        let signal = TlsReloadSignal::new();
        let (connection, _peer) = tokio::io::duplex(64);
        let mut connection = GenerationDrainedConnection::new(
            connection,
            signal.current_generation(),
            Arc::clone(&signal),
            Duration::from_secs(3),
        );

        signal.publish_successor();
        let read = tokio::spawn(async move {
            let mut byte = [0_u8; 1];
            connection.read_exact(&mut byte).await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(!read.is_finished());
        tokio::time::advance(Duration::from_secs(1)).await;
        let error = read
            .await
            .expect("drained read task")
            .expect_err("predecessor connection must be retired");
        assert_eq!(error.kind(), io::ErrorKind::ConnectionAborted);
    }

    // req: NET-001, NET-002, NET-003, NET-004, NET-007, SEC-001
    #[cfg(unix)]
    #[tokio::test]
    async fn mtls_listener_verifies_client_certificate_and_requires_bearer_capability() {
        use std::num::NonZeroU32;

        use riffdb_client_rust::{CallMetadata, RiffDbClient, v1};
        use riffdb_config::{
            CanonicalHttpsEndpoint, ClientTlsIdentity, DirectTlsListenerConfig, ProtectedFilePath,
            ServerTlsFiles, TlsClientConfig, TlsServerIdentity, issue_tls_bundle_at,
            write_protected_pem_file,
        };

        let scope =
            tempfile::TempDir::with_prefix("riffdb-mtls-test-").expect("create mTLS test dir");
        let root = scope.path().to_path_buf();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("protect root");

        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve test port");
        let port = probe.local_addr().expect("test address").port();
        drop(probe);
        let public_endpoint = CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.1:{port}"))
            .expect("public endpoint");

        let bundle = issue_tls_bundle_at(
            &riffdb_config::SystemRandom::new(),
            &public_endpoint,
            1_767_225_600,
            365,
            true,
        )
        .expect("issue mTLS bundle");
        let untrusted_bundle = issue_tls_bundle_at(
            &riffdb_config::SystemRandom::new(),
            &public_endpoint,
            1_767_225_600,
            365,
            true,
        )
        .expect("issue untrusted mTLS bundle");

        let ca_cert = root.join("ca.pem");
        let server_cert = root.join("server.pem");
        let server_key = root.join("server.key");
        let client_cert = root.join("client.pem");
        let client_key = root.join("client.key");
        let untrusted_client_cert = root.join("untrusted-client.pem");
        let untrusted_client_key = root.join("untrusted-client.key");

        write_protected_pem_file(&ca_cert, bundle.ca().certificate_pem(), false).expect("ca.pem");
        write_protected_pem_file(&server_cert, bundle.server().certificate_pem(), false)
            .expect("server.pem");
        write_protected_pem_file(&server_key, bundle.server().private_key_pem(), true)
            .expect("server.key");
        let client_id_pem = bundle.client().expect("client identity");
        write_protected_pem_file(&client_cert, client_id_pem.certificate_pem(), false)
            .expect("client.pem");
        write_protected_pem_file(&client_key, client_id_pem.private_key_pem(), true)
            .expect("client.key");
        let untrusted_client_pem = untrusted_bundle.client().expect("untrusted client");
        write_protected_pem_file(
            &untrusted_client_cert,
            untrusted_client_pem.certificate_pem(),
            false,
        )
        .expect("untrusted-client.pem");
        write_protected_pem_file(
            &untrusted_client_key,
            untrusted_client_pem.private_key_pem(),
            true,
        )
        .expect("untrusted-client.key");

        let server_files = ServerTlsFiles::new(
            ProtectedFilePath::new(server_cert.clone()).expect("server cert"),
            ProtectedFilePath::new(server_key.clone()).expect("server key"),
        )
        .expect("server files")
        .with_client_ca(ProtectedFilePath::new(ca_cert.clone()).expect("client ca"))
        .expect("mTLS client CA");
        let listener = DirectTlsListenerConfig::new(
            format!("127.0.0.1:{port}").parse().expect("bind address"),
            public_endpoint.clone(),
            server_files,
            ListenerBounds::alpha_default(),
        )
        .expect("direct mTLS listener");

        let (initializing, _activator, issuer) = RiffDbService::begin_initialization();
        let lifecycle = Arc::new(ProductionLifecycleRoute::new(
            initializing,
            issuer,
            RuntimeRoutingState::new(),
        ));
        let route: Arc<dyn GrpcLifecycleRoute> = lifecycle.clone();
        let application = GrpcApplication::new(
            route,
            GrpcRequestLimits::new(REQUEST_DURATION_LIMIT).expect("fixed request limit"),
        );
        let mut transport =
            HostedGrpc::bind(ApplicationListenerConfig::DirectTls(listener), &application)
                .expect("bind mTLS listener");

        // 1. Client without client certificate is rejected by mTLS listener
        let no_client_cert_cfg = TlsClientConfig::new(
            public_endpoint.clone(),
            ProtectedFilePath::new(ca_cert.clone()).expect("ca path"),
            TlsServerIdentity::parse("127.0.0.1").expect("server identity"),
            Duration::from_secs(5),
            Duration::from_secs(30),
            NonZeroU32::new(1).expect("pool"),
            NonZeroU32::new(64).expect("streams"),
        )
        .expect("no-client-cert config");
        match RiffDbClient::connect_verified_tls(&no_client_cert_cfg).await {
            Err(_) => {}
            Ok(mut unauth_client) => {
                assert!(
                    unauth_client
                        .health(
                            v1::HealthRequest { request_id: None },
                            &CallMetadata::default(),
                        )
                        .await
                        .is_err(),
                    "connection without client certificate must fail mTLS handshake"
                );
            }
        }

        // 2. Client with untrusted client certificate is rejected
        let untrusted_client_cfg = no_client_cert_cfg
            .clone()
            .with_client_identity(
                ClientTlsIdentity::new(
                    ProtectedFilePath::new(untrusted_client_cert).expect("untrusted cert"),
                    ProtectedFilePath::new(untrusted_client_key).expect("untrusted key"),
                )
                .expect("untrusted identity"),
            )
            .expect("with untrusted client identity");
        match RiffDbClient::connect_verified_tls(&untrusted_client_cfg).await {
            Err(_) => {}
            Ok(mut untrusted_client) => {
                assert!(
                    untrusted_client
                        .health(
                            v1::HealthRequest { request_id: None },
                            &CallMetadata::default(),
                        )
                        .await
                        .is_err(),
                    "connection with untrusted client certificate must fail mTLS handshake"
                );
            }
        }

        // 3. Client with valid client certificate succeeds mTLS handshake, and NET-004 still requires bearer token for protected RPCs
        let valid_mtls_cfg = no_client_cert_cfg
            .with_client_identity(
                ClientTlsIdentity::new(
                    ProtectedFilePath::new(client_cert).expect("client cert"),
                    ProtectedFilePath::new(client_key).expect("client key"),
                )
                .expect("client identity"),
            )
            .expect("with valid client identity");
        let mut client = RiffDbClient::connect_verified_tls(&valid_mtls_cfg)
            .await
            .expect("connect over mTLS");
        let health = client
            .health(
                v1::HealthRequest { request_id: None },
                &CallMetadata::default(),
            )
            .await
            .expect("health over mTLS");
        assert!(matches!(
            health.result,
            Some(v1::health_response::Result::PreBootstrap(_))
        ));

        // NET-004: mTLS client certificate never asserts a RiffDB capability; protected RPC without bearer token fails closed.
        let unauthenticated_op = client
            .revoke_capability(
                v1::RevokeCapabilityRequest {
                    request_id: Vec::new(),
                    capability_id: vec![0_u8; 16],
                    reason: 1,
                },
                &CallMetadata::default(),
            )
            .await;
        assert!(
            unauthenticated_op.is_err(),
            "NET-004: mTLS peer certificate must not bypass bearer capability authentication"
        );

        lifecycle.stop();
        drop(client);
        transport
            .drain_after_signal()
            .await
            .expect("drain mTLS listener");
    }

    // req: NET-001, NET-003, NET-007
    #[cfg(unix)]
    #[tokio::test]
    async fn auto_issued_x509_bundle_passes_direct_tls_and_mtls_verification() {
        use std::num::{NonZeroU16, NonZeroU32};

        use riffdb_client_rust::{CallMetadata, RiffDbClient, v1};
        use riffdb_config::{
            AutoIssueTlsConfig, CanonicalHttpsEndpoint, ClientTlsIdentity, DirectTlsListenerConfig,
            ProtectedFilePath, ServerTlsFiles, TlsClientConfig, TlsServerIdentity,
        };

        let scope = tempfile::TempDir::with_prefix("riffdb-auto-issue-test-")
            .expect("create auto-issue test dir");
        let root = scope.path().to_path_buf();
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("protect root");

        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve test port");
        let port = probe.local_addr().expect("test address").port();
        drop(probe);
        let public_endpoint = CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.1:{port}"))
            .expect("public endpoint");

        let ca_cert = root.join("ca.pem");
        let ca_key = root.join("ca.key");
        let server_cert = root.join("server.pem");
        let server_key = root.join("server.key");
        let client_cert = root.join("client.pem");
        let client_key = root.join("client.key");

        let auto_issue = AutoIssueTlsConfig::new(
            ProtectedFilePath::new(ca_cert.clone()).expect("ca cert"),
            ProtectedFilePath::new(ca_key.clone()).expect("ca key"),
            NonZeroU16::new(30).expect("validity days"),
        )
        .expect("auto issue config");
        let server_files = ServerTlsFiles::new(
            ProtectedFilePath::new(server_cert.clone()).expect("server cert"),
            ProtectedFilePath::new(server_key.clone()).expect("server key"),
        )
        .expect("server files")
        .with_client_ca(ProtectedFilePath::new(ca_cert.clone()).expect("client ca"))
        .expect("with client ca")
        .with_auto_issue(auto_issue)
        .expect("with auto issue");
        let listener = DirectTlsListenerConfig::new(
            format!("127.0.0.1:{port}").parse().expect("bind address"),
            public_endpoint.clone(),
            server_files,
            ListenerBounds::alpha_default(),
        )
        .expect("direct TLS listener with auto_issue");

        let (initializing, _activator, issuer) = RiffDbService::begin_initialization();
        let lifecycle = Arc::new(ProductionLifecycleRoute::new(
            initializing,
            issuer,
            RuntimeRoutingState::new(),
        ));
        let route: Arc<dyn GrpcLifecycleRoute> = lifecycle.clone();
        let application = GrpcApplication::new(
            route,
            GrpcRequestLimits::new(REQUEST_DURATION_LIMIT).expect("fixed request limit"),
        );
        let mut transport =
            HostedGrpc::bind(ApplicationListenerConfig::DirectTls(listener), &application)
                .expect("auto-provision X.509 bundle and bind listener");

        assert!(ca_cert.is_file() && ca_key.is_file());
        assert!(server_cert.is_file() && server_key.is_file());
        assert!(client_cert.is_file() && client_key.is_file());
        assert_eq!(
            fs::symlink_metadata(&server_key)
                .expect("server key meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::symlink_metadata(&ca_key)
                .expect("ca key meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::symlink_metadata(&client_key)
                .expect("client key meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );

        let mtls_cfg = TlsClientConfig::new(
            public_endpoint,
            ProtectedFilePath::new(ca_cert).expect("ca path"),
            TlsServerIdentity::parse("127.0.0.1").expect("server identity"),
            Duration::from_secs(5),
            Duration::from_secs(30),
            NonZeroU32::new(1).expect("pool"),
            NonZeroU32::new(64).expect("streams"),
        )
        .expect("client config")
        .with_client_identity(
            ClientTlsIdentity::new(
                ProtectedFilePath::new(client_cert).expect("client cert"),
                ProtectedFilePath::new(client_key).expect("client key"),
            )
            .expect("client identity"),
        )
        .expect("with client identity");

        let mut client = RiffDbClient::connect_verified_tls(&mtls_cfg)
            .await
            .expect("connect to auto-issued mTLS listener");
        let health = client
            .health(
                v1::HealthRequest { request_id: None },
                &CallMetadata::default(),
            )
            .await
            .expect("health over auto-issued mTLS");
        assert!(matches!(
            health.result,
            Some(v1::health_response::Result::PreBootstrap(_))
        ));

        lifecycle.stop();
        drop(client);
        transport
            .drain_after_signal()
            .await
            .expect("drain auto-issued mTLS listener");
    }

    // req: NET-001, NET-003
    #[test]
    fn multi_san_x509_bundle_verifies_dns_and_ip_identities() {
        let identities = [
            TlsServerIdentity::parse("localhost").expect("localhost"),
            TlsServerIdentity::parse("riffdbd").expect("riffdbd"),
            TlsServerIdentity::parse("127.0.0.1").expect("127.0.0.1"),
        ];
        let bundle = riffdb_config::issue_tls_bundle_for_identities_at(
            &riffdb_config::SystemRandom::new(),
            &identities,
            1_767_225_600,
            365,
            false,
        )
        .expect("issue multi-SAN bundle");
        let cert_pem = bundle.server().certificate_pem().as_bytes();
        for identity in &identities {
            verify_certificate_identity(cert_pem, identity)
                .expect("every issued SAN verifies with webpki");
        }
        let unmatched = TlsServerIdentity::parse("unmatched.example.com").expect("unmatched");
        assert!(verify_certificate_identity(cert_pem, &unmatched).is_err());
    }

    // req: NET-001, NET-003
    #[test]
    fn f189_auto_issue_renewal_fails_closed_on_existing_ca_and_reload_updates_schedule() {
        let root =
            std::env::temp_dir().join(format!("riffdb-f189-renewal-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("create test root");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("protect root");
        }

        let endpoint = riffdb_config::CanonicalHttpsEndpoint::parse("https://127.0.0.1:4443")
            .expect("endpoint");
        let ca_cert = root.join("ca.pem");
        let ca_key = root.join("ca.key");
        let server_cert = root.join("server.pem");
        let server_key = root.join("server.key");

        // 1. Initial auto-issue provisions CA + leaf cleanly.
        renew_auto_issued_tls_files_at(
            &server_cert,
            &server_key,
            &ca_cert,
            &ca_key,
            None,
            &endpoint,
            30,
            false,
            false,
        )
        .expect("initial auto-issue succeeds");
        let original_ca_pem = fs::read_to_string(&ca_cert).expect("read original ca");
        let original_server_pem = fs::read_to_string(&server_cert).expect("read original leaf");

        // 2. Forced leaf renewal under valid CA reissues leaf while preserving CA byte-for-byte.
        renew_auto_issued_tls_files_at(
            &server_cert,
            &server_key,
            &ca_cert,
            &ca_key,
            None,
            &endpoint,
            30,
            false,
            true,
        )
        .expect("forced leaf renewal under valid CA succeeds");
        assert_eq!(
            fs::read_to_string(&ca_cert).expect("ca after reissue"),
            original_ca_pem,
            "leaf renewal must preserve existing CA byte-for-byte"
        );
        assert_ne!(
            fs::read_to_string(&server_cert).expect("leaf after reissue"),
            original_server_pem,
            "forced leaf renewal must write a fresh leaf certificate"
        );

        // 3. Corrupt existing CA key MUST fail closed and NEVER overwrite ca.pem!
        riffdb_config::write_protected_pem_file(&ca_key, "not-a-valid-ca-key", true)
            .expect("write corrupt ca key");
        let corrupt_err = renew_auto_issued_tls_files_at(
            &server_cert,
            &server_key,
            &ca_cert,
            &ca_key,
            None,
            &endpoint,
            30,
            false,
            true,
        );
        assert!(
            matches!(corrupt_err, Err(DaemonError::TlsConfiguration)),
            "corrupt existing CA must fail closed with TlsConfiguration, got {corrupt_err:?}"
        );
        assert_eq!(
            fs::read_to_string(&ca_cert).expect("ca preserved on failure"),
            original_ca_pem,
            "existing ca.pem must never be silently overwritten on renewal failure"
        );

        // 4. force_leaf_renewal with missing CA files MUST fail closed rather than minting a new CA.
        let _ = fs::remove_file(&ca_cert);
        let _ = fs::remove_file(&ca_key);
        let missing_err = renew_auto_issued_tls_files_at(
            &server_cert,
            &server_key,
            &ca_cert,
            &ca_key,
            None,
            &endpoint,
            30,
            false,
            true,
        );
        assert!(
            matches!(missing_err, Err(DaemonError::TlsAutoIssueCaMissing)),
            "force_leaf_renewal with missing CA must fail closed, got {missing_err:?}"
        );
        assert!(
            !ca_cert.exists() && !ca_key.exists(),
            "force_leaf_renewal must not mint a replacement CA when CA files are absent"
        );

        let _ = fs::remove_dir_all(&root);
    }

    fn f189_protected_root(label: &str) -> (tempfile::TempDir, PathBuf) {
        let scope = tempfile::TempDir::with_prefix(format!("riffdb-f189-{label}-"))
            .expect("create f189 test dir");
        let root = scope.path().to_path_buf();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).expect("protect root");
        }
        (scope, root)
    }

    // req: NET-001, NET-003
    #[test]
    fn f189_start_up_with_a_leaf_but_no_ca_fails_closed_and_joint_removal_reissues() {
        let (_scope, root) = f189_protected_root("orphan-leaf");
        let endpoint = riffdb_config::CanonicalHttpsEndpoint::parse("https://127.0.0.1:4443")
            .expect("endpoint");
        let (ca_cert, ca_key) = (root.join("ca.pem"), root.join("ca.key"));
        let (leaf, leaf_key) = (root.join("server.pem"), root.join("server.key"));
        let start_up = || {
            renew_auto_issued_tls_files_at(
                &leaf, &leaf_key, &ca_cert, &ca_key, None, &endpoint, 30, false, false,
            )
        };

        // First issuance: no leaf and no CA.
        start_up().expect("first issuance");
        let first_ca = fs::read_to_string(&ca_cert).expect("first ca");
        let first_leaf = fs::read_to_string(&leaf).expect("first leaf");

        // Both CA files gone, leaf still present: not a first issuance.
        fs::remove_file(&ca_cert).expect("remove ca");
        fs::remove_file(&ca_key).expect("remove ca key");
        let orphaned = start_up();
        assert!(
            matches!(orphaned, Err(DaemonError::TlsAutoIssueCaMissing)),
            "a leaf without its CA must fail closed with a typed error, got {orphaned:?}"
        );
        assert_eq!(
            orphaned.expect_err("typed error").kind(),
            "tls_auto_issue_ca_missing"
        );
        assert!(!ca_cert.exists() && !ca_key.exists(), "no CA may be minted");
        assert_eq!(fs::read_to_string(&leaf).expect("leaf kept"), first_leaf);

        // A leaf key alone is still leaf material.
        fs::remove_file(&leaf).expect("remove leaf");
        assert!(matches!(
            start_up(),
            Err(DaemonError::TlsAutoIssueCaMissing)
        ));
        assert!(!ca_cert.exists() && !ca_key.exists() && !leaf.exists());

        // Exactly one CA file present is the same condition, whichever it is
        // and whether or not a leaf exists.
        for (present, private) in [(&ca_cert, false), (&ca_key, true)] {
            riffdb_config::write_protected_pem_file(present, "placeholder", private)
                .expect("write one ca file");
            assert!(
                matches!(start_up(), Err(DaemonError::TlsAutoIssueCaMissing)),
                "one CA file without the other must report the CA as missing"
            );
            fs::remove_file(present).expect("remove ca file");
        }

        // A writer that panicked while holding the path's file lock must not
        // disable issuance and renewal for the rest of the process.
        let owner = auto_issue_renewal_owner(&leaf);
        let _ = std::thread::spawn(move || {
            let _guard = owner.files.lock().expect("lock before panic");
            panic!("poison the auto-issue file lock");
        })
        .join();

        // The registry keys on the canonical path, so two spellings of one
        // leaf path share an owner.
        assert!(Arc::ptr_eq(
            &auto_issue_renewal_owner(&leaf_key),
            &auto_issue_renewal_owner(&root.join(".").join("server.key")),
        ));

        // The documented procedure: leaf and CA removed together re-issues
        // both, under a new CA that clients must re-pin.
        fs::remove_file(&leaf_key).expect("remove leaf key");
        start_up().expect("re-issuance after joint removal");
        assert_ne!(fs::read_to_string(&ca_cert).expect("new ca"), first_ca);
        assert_ne!(fs::read_to_string(&leaf).expect("new leaf"), first_leaf);
        start_up().expect("the re-issued files are valid at the next start-up");
    }

    // req: NET-001, NET-003
    #[test]
    fn f189_one_renewal_owner_per_certificate_path_and_failure_is_reported_once_per_streak() {
        let (_scope, root) = f189_protected_root("owner");
        let shared = root.join("server.pem");
        let grpc = auto_issue_renewal_owner(&shared);
        let hosted = auto_issue_renewal_owner(&shared);
        assert!(
            Arc::ptr_eq(&grpc, &hosted),
            "listeners sharing a leaf path must share one renewal owner"
        );
        assert!(!Arc::ptr_eq(
            &grpc,
            &auto_issue_renewal_owner(&root.join("other.pem"))
        ));

        // One identity's in-flight renewal is every identity's.
        assert!(!grpc.in_flight.swap(true, Ordering::AcqRel));
        assert!(hosted.in_flight.load(Ordering::Acquire));
        grpc.in_flight.store(false, Ordering::Release);

        // A failure streak is reported once; success re-arms the report.
        assert!(grpc.record_renewal_outcome(false));
        assert!(!hosted.record_renewal_outcome(false));
        assert!(!hosted.record_renewal_outcome(true));
        assert!(grpc.record_renewal_outcome(false));
    }

    // req: NET-001, NET-003
    #[test]
    fn f189_concurrent_writers_of_one_tls_file_never_share_a_staging_file() {
        let (_scope, root) = f189_protected_root("staging");
        let target = root.join("server.pem");
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let writers: Vec<_> = (0..8)
            .map(|writer| {
                let target = target.clone();
                let barrier = Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    (0..50)
                        .map(|round| {
                            riffdb_config::write_protected_pem_file(
                                &target,
                                &format!("writer {writer} round {round}\n").repeat(64),
                                false,
                            )
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        for writer in writers {
            for result in writer.join().expect("writer thread") {
                result.expect("every concurrent write of one TLS file must succeed");
            }
        }
        let written = fs::read_to_string(&target).expect("final contents");
        let first_line = written.lines().next().expect("one complete write");
        assert!(
            written.lines().all(|line| line == first_line) && written.lines().count() == 64,
            "the published file must be one writer's complete contents"
        );
        let leftovers: Vec<_> = fs::read_dir(&root)
            .expect("read root")
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name() != "server.pem")
            .collect();
        assert!(
            leftovers.is_empty(),
            "staging files left behind: {leftovers:?}"
        );
    }

    // req: NET-001, NET-003
    #[tokio::test(start_paused = true)]
    async fn f189_hosted_listeners_check_auto_issued_renewal_while_idle() {
        use std::num::NonZeroU16;

        use riffdb_config::{
            AutoIssueTlsConfig, CanonicalHttpsEndpoint, DirectTlsListenerConfig, ProtectedFilePath,
            ServerTlsFiles,
        };

        let (_scope, root) = f189_protected_root("idle-poll");
        let listener_for = |auto_issue: bool| {
            let dir = root.join(if auto_issue { "auto" } else { "static" });
            let files = ServerTlsFiles::new(
                ProtectedFilePath::new(dir.join("server.pem")).expect("server cert"),
                ProtectedFilePath::new(dir.join("server.key")).expect("server key"),
            )
            .expect("server files");
            let files = if auto_issue {
                files
                    .with_auto_issue(
                        AutoIssueTlsConfig::new(
                            ProtectedFilePath::new(dir.join("ca.pem")).expect("ca cert"),
                            ProtectedFilePath::new(dir.join("ca.key")).expect("ca key"),
                            NonZeroU16::new(30).expect("validity days"),
                        )
                        .expect("auto issue config"),
                    )
                    .expect("with auto issue")
            } else {
                files
            };
            DirectTlsListenerConfig::new(
                "127.0.0.1:4443".parse().expect("bind address"),
                CanonicalHttpsEndpoint::parse("https://127.0.0.1:4443").expect("endpoint"),
                files,
                ListenerBounds::alpha_default(),
            )
            .expect("direct TLS listener")
        };

        let mut identity =
            ReloadableHttp1TlsIdentity::load(&listener_for(true)).expect("auto-issued identity");
        let poll = |identity: &mut ReloadableHttp1TlsIdentity| {
            let waker = std::task::Waker::noop();
            identity.poll_proactive_renewal(&mut Context::from_waker(waker))
        };
        assert!(
            poll(&mut identity),
            "the first idle poll checks immediately"
        );
        assert!(
            !poll(&mut identity),
            "no check is due before the next period"
        );
        tokio::time::advance(AUTO_ISSUE_RENEWAL_POLL_INTERVAL - Duration::from_secs(1)).await;
        assert!(!poll(&mut identity));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(
            poll(&mut identity),
            "an idle hosted listener must check renewal every period without a handshake"
        );

        // A listener with operator-provided files has nothing to renew. Reuse
        // the auto-issued files as its static material.
        let auto_dir = root.join("auto");
        let static_dir = root.join("static");
        fs::create_dir_all(&static_dir).expect("static dir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&static_dir, fs::Permissions::from_mode(0o700))
                .expect("protect static dir");
        }
        for (name, private) in [("server.pem", false), ("server.key", true)] {
            riffdb_config::write_protected_pem_file(
                &static_dir.join(name),
                &fs::read_to_string(auto_dir.join(name)).expect("issued file"),
                private,
            )
            .expect("copy issued file");
        }
        let mut static_identity =
            ReloadableHttp1TlsIdentity::load(&listener_for(false)).expect("static identity");
        assert!(!poll(&mut static_identity));
    }
}
