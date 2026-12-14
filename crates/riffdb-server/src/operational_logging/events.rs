//! Closed operator events. No constructor accepts caller prose or raw values.

use riffdb_types::exact_provider_budget_v1::{BudgetObservation, EXACT_PROVIDER_BUDGET_BYTES};
use serde_json::{Value, json};
use tracing::Level;

use crate::inventory_reload::InventoryReloadError;

pub(super) const TARGET: &str = "riffdb_server::operational";
pub(super) const MAX_RECORD_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum Component {
    Server,
    Configuration,
    Projection,
    Outbox,
    Replication,
    Retention,
    Telemetry,
    Storage,
    Transport,
}

impl Component {
    pub(crate) fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "server" => Self::Server,
            "configuration" => Self::Configuration,
            "projection" => Self::Projection,
            "outbox" => Self::Outbox,
            "replication" => Self::Replication,
            "retention" => Self::Retention,
            "telemetry" => Self::Telemetry,
            "storage" => Self::Storage,
            "transport" => Self::Transport,
            _ => return None,
        })
    }

    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::Configuration => "configuration",
            Self::Projection => "projection",
            Self::Outbox => "outbox",
            Self::Replication => "replication",
            Self::Retention => "retention",
            Self::Telemetry => "telemetry",
            Self::Storage => "storage",
            Self::Transport => "transport",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Lifecycle {
    Starting,
    Stopped,
    Failed,
}

pub(crate) enum OperationalEvent<'a> {
    Failure(&'a crate::daemon::DaemonError),
    Diagnostic(super::diagnostics::Diagnostic<'a>),
    ShutdownProgress {
        stage: usize,
        complete: bool,
        elapsed_us: u64,
    },
    StorageRelease {
        complete: bool,
        elapsed_us: u64,
    },
    StartupSelection(&'a riffdb_storage_redb::RedbStructuralEvidenceSession),
    TransportReloadRejected {
        material: bool,
    },
    /// A runtime renewal of an auto-issued leaf certificate failed closed.
    TransportRenewalFailed,
    RuntimeStopped(crate::runtime_support::RuntimeStopReason),
    ArchiveUnavailable(&'a riffdb_types::ArchiveNameV1),
    #[cfg(feature = "test-fixtures")]
    MaintenanceDrainFailure,
    ArchiveFailure {
        name: &'a riffdb_types::ArchiveNameV1,
        error: riffdb_storage_api::ArchiveConsumerErrorV1,
    },
    /// An archive worker's backup carries another release's decoded identity:
    /// the worker stops extending the archive and changes nothing in it
    /// (`ADR-0404` Amendment 1 decision 1).
    ArchiveFormatRefused {
        name: &'a riffdb_types::ArchiveNameV1,
        refusal: riffdb_storage_api::DurableFormatPreflightError,
    },
    /// A recovery-mode restore no authority could authorize named a backup
    /// another release wrote: the caller received the uniform denial and
    /// this record is the refusal (`ADR-0404` Amendment 2 decision 2).
    RecoveryFormatRefused {
        backup: &'a riffdb_types::BackupNameV1,
        refusal: riffdb_storage_api::DurableFormatPreflightError,
    },
    /// A recovery-mode archive restore without a live authority failed before
    /// its staged authorization; the caller received the uniform denial and
    /// this record names the masked fault class (`ADR-0404` Amendment 2).
    RecoveryArchiveFaultMasked {
        backup: &'a riffdb_types::BackupNameV1,
        archive: &'a riffdb_types::ArchiveNameV1,
        configured: bool,
        fault: &'static str,
    },
    OutboxArchiveUnavailable {
        error: riffdb_outbox::LocalArchiveError,
    },
    RetentionRefused {
        site: crate::retention_worker::RetentionRefusalSite,
        kind: riffdb_storage_api::StorageErrorKind,
    },
    /// A promoted store still held follower stages of contract migrations
    /// the former primary had not finished replicating, or dropped a held
    /// cutover under an explicit accepted-loss promotion (`ADR-0380` decision 15).
    PromotionAbandonedMigration {
        operations: usize,
        stages_discarded: bool,
        dropped_cutover_operation_id: Option<String>,
        dropped_cutover_candidate_bundle_hash: Option<String>,
    },
    /// A retired promotion's external receipt is absent and unacknowledged
    /// (`ADR-0379` decision 11). The primary stays ready.
    PromotionReceiptMissing,
    /// A control-plane follower's source refused it as behind an epoch step
    /// for `attempts` consecutive reconnects. It keeps retrying at the
    /// bounded backoff; its replication health is degraded until it applies
    /// a frame again.
    FollowerBehindEpochStep {
        attempts: u32,
    },
    /// A follower's source has refused it, for `reason`, for at least the
    /// stall period. Repeated at most once a minute per reason while the
    /// refusals last; the follower keeps retrying at its bounded backoff and
    /// its replication health is degraded meanwhile.
    FollowerSourceRefusing {
        reason: crate::replication_follower_refusal::SourceRefusalReason,
        refusing_for: std::time::Duration,
        /// False for a terminal authorization refusal, reported at once.
        retry: bool,
    },
    /// The source accepts the follower again after a reported refusal.
    FollowerSourceAccepted {
        reason: crate::replication_follower_refusal::SourceRefusalReason,
        refused_for: std::time::Duration,
    },
    /// The designated primary could not register a member's or learner's
    /// hold, so it refuses that member's streams as `not_member` (`ADR-0410`
    /// Amendment 3 decision 6). Written at most once a minute per member and
    /// reason; it names the member's node id and the closed reason, nothing
    /// else.
    MemberRegistrationRefused {
        node_id: u64,
        reason: riffdb_storage_api::ControlRegistrationRefusalV1,
    },
    /// The designated primary established a member stream, which appends no
    /// service audit (`ADR-0387` Amendment 8 item 2). Written at most once a
    /// minute per member; it names the member's node id, the stream's phase
    /// and how many records were suppressed since the last, nothing else.
    MemberStreamOpened {
        node_id: u64,
        phase: &'static str,
        suppressed: u64,
    },
    /// An established member stream ended. Written at most once a minute per
    /// member and reason; it names the member's node id, the phase, the
    /// closed reason and how many records were suppressed, nothing else.
    MemberStreamEnded {
        node_id: u64,
        phase: &'static str,
        reason: &'static str,
        suppressed: u64,
    },
    /// A follower refused to prepare a proposed contract cutover (`ADR-0380`
    /// decision 8): trial apply failed, the divergent stage was discarded, and
    /// follower health is degraded until the stage is rebuilt and ready again.
    FollowerCutoverPrepareRefused {
        operation_id: riffdb_types::ContractMigrationOperationId,
        attempt: u64,
        reason: &'static str,
    },
    /// A silent follower holding an unheld contract cutover `C` diverged from
    /// the current primary's lineage (`ADR-0380` decision 14): `C` was never
    /// held and is abandoned (`unheld_cutover_abandoned`).
    FollowerUnheldCutoverAbandoned {
        operation_id: riffdb_types::ContractMigrationOperationId,
        attempt: u64,
    },
    /// Writes to `database` were refused for storage capacity (`ADR-0420`
    /// decision 8). Written at most once a minute per reason and database;
    /// it carries no key, value, path or principal.
    StorageCapacityRefused {
        database: &'a riffdb_types::DatabaseAlias,
        reason: riffdb_service::StorageCapacityRefusal,
    },
    Lifecycle(Lifecycle),
    ReloadUnavailable,
    ReloadRejected {
        reason: &'a InventoryReloadError,
        database: Option<&'a riffdb_types::DatabaseAlias>,
    },
    ReloadApplied {
        added: usize,
        removed: usize,
    },
    Provider(Option<BudgetObservation>),
    WorkerUnavailable(Component),
    ExportState {
        signal: riffdb_observability::TelemetrySignal,
        failure: Option<riffdb_observability::TelemetryDisposition>,
    },
    SinkState {
        destination: riffdb_observability::LogDestination,
        failed: bool,
    },
}

impl OperationalEvent<'_> {
    pub(super) fn description(&self) -> (&'static str, &'static str, Component, Level) {
        match self {
            Self::ExportState {
                failure: Some(_), ..
            } => (
                "RDB-LOG-0610",
                "telemetry export failed; inspect bounded delivery counters and collector health",
                Component::Telemetry,
                Level::WARN,
            ),
            Self::ExportState { failure: None, .. } => (
                "RDB-LOG-0611",
                "telemetry export recovered",
                Component::Telemetry,
                Level::INFO,
            ),
            Self::SinkState { failed: true, .. } => (
                "RDB-LOG-0600",
                "log sink write failed; other sinks continue independently",
                Component::Telemetry,
                Level::WARN,
            ),
            Self::SinkState { failed: false, .. } => (
                "RDB-LOG-0601",
                "log sink delivery recovered",
                Component::Telemetry,
                Level::INFO,
            ),
            Self::Diagnostic(super::diagnostics::Diagnostic::DebugProfile) => (
                "RDB-LOG-0901",
                "debug build cannot qualify release performance",
                Component::Server,
                Level::WARN,
            ),
            Self::Diagnostic(super::diagnostics::Diagnostic::PromotionRetryReady) => (
                "RDB-LOG-0902",
                "promotion retry ready",
                Component::Replication,
                Level::INFO,
            ),
            Self::Diagnostic(_) | Self::ShutdownProgress { .. } | Self::StorageRelease { .. } => (
                "RDB-LOG-0900",
                "bounded process evidence",
                Component::Server,
                Level::INFO,
            ),
            Self::StartupSelection(_) => (
                "RDB-LOG-0500",
                "startup validation selected",
                Component::Storage,
                Level::INFO,
            ),
            Self::TransportReloadRejected { .. } => (
                "RDB-LOG-0103",
                "TLS reload rejected; previous configuration remains active",
                Component::Transport,
                Level::WARN,
            ),
            Self::TransportRenewalFailed => (
                "RDB-LOG-0104",
                "TLS certificate renewal failed; previous certificate remains active",
                Component::Transport,
                Level::WARN,
            ),
            Self::RuntimeStopped(_) => (
                "RDB-LOG-0005",
                "service runtime stopped",
                Component::Server,
                Level::ERROR,
            ),
            Self::ArchiveUnavailable(_) => (
                "RDB-LOG-0303",
                "archive source unavailable",
                Component::Replication,
                Level::WARN,
            ),
            #[cfg(feature = "test-fixtures")]
            Self::MaintenanceDrainFailure => (
                "RDB-LOG-0304",
                "maintenance background workers did not drain",
                Component::Server,
                Level::WARN,
            ),
            Self::ArchiveFailure { .. } => (
                "RDB-LOG-0301",
                "archive worker failed",
                Component::Replication,
                Level::WARN,
            ),
            // The structured failure record `ADR-0404` Amendment 1 decision 1
            // names, as a start refused for another release's format logs it.
            Self::ArchiveFormatRefused { .. } => (
                "RDB-LOG-0004",
                "archive worker refused a backup another release wrote",
                Component::Replication,
                Level::ERROR,
            ),
            Self::RecoveryArchiveFaultMasked { .. } => (
                "RDB-LOG-0308",
                "recovery archive restore denied before staged authorization",
                Component::Storage,
                Level::WARN,
            ),
            Self::RecoveryFormatRefused { .. } => (
                "RDB-LOG-0004",
                "unauthorized recovery restore named a backup another release wrote",
                Component::Storage,
                Level::ERROR,
            ),
            Self::OutboxArchiveUnavailable { .. } => (
                "RDB-LOG-0305",
                "durable local outbox archive unavailable",
                Component::Outbox,
                Level::WARN,
            ),
            Self::PromotionAbandonedMigration { .. } => (
                "RDB-LOG-0306",
                "promotion abandoned an unfinished contract migration; this primary serves the previous contract",
                Component::Replication,
                Level::WARN,
            ),
            Self::PromotionReceiptMissing => (
                "RDB-LOG-0307",
                "the external receipt of this primary's retired promotion is missing; the primary stays ready",
                Component::Replication,
                Level::WARN,
            ),
            Self::FollowerBehindEpochStep { .. } => (
                "RDB-LOG-0308",
                "the replication source keeps refusing this follower as behind its epoch step; the follower keeps retrying",
                Component::Replication,
                Level::WARN,
            ),
            Self::FollowerSourceRefusing { .. } => (
                "RDB-LOG-0309",
                "the replication source keeps refusing this follower",
                Component::Replication,
                Level::WARN,
            ),
            Self::FollowerSourceAccepted { .. } => (
                "RDB-LOG-0310",
                "the replication source accepts this follower again",
                Component::Replication,
                Level::INFO,
            ),
            Self::MemberRegistrationRefused { .. } => (
                "RDB-LOG-0312",
                "the primary could not register a member's hold; the member is refused as not a member until it is registered",
                Component::Replication,
                Level::WARN,
            ),
            Self::MemberStreamOpened { .. } => (
                "RDB-LOG-0313",
                "a member stream was established",
                Component::Replication,
                Level::INFO,
            ),
            Self::MemberStreamEnded { .. } => (
                "RDB-LOG-0314",
                "a member stream ended",
                Component::Replication,
                Level::INFO,
            ),
            Self::FollowerCutoverPrepareRefused { .. } => (
                "RDB-LOG-0315",
                "follower refused to prepare a proposed contract cutover; divergent stage discarded",
                Component::Replication,
                Level::WARN,
            ),
            Self::FollowerUnheldCutoverAbandoned { .. } => (
                "RDB-LOG-0316",
                "unheld contract cutover abandoned after primary lineage diverged",
                Component::Replication,
                Level::WARN,
            ),
            Self::StorageCapacityRefused { .. } => (
                "RDB-LOG-0311",
                "writes refused for storage capacity",
                Component::Storage,
                Level::WARN,
            ),
            Self::RetentionRefused { .. } => (
                "RDB-LOG-0302",
                "retention lane refused",
                Component::Retention,
                Level::ERROR,
            ),
            Self::Failure(_) => (
                "RDB-LOG-0004",
                "server lifecycle failed",
                Component::Server,
                Level::ERROR,
            ),
            Self::Lifecycle(Lifecycle::Starting) => (
                "RDB-LOG-0001",
                "server starting",
                Component::Server,
                Level::INFO,
            ),
            Self::Lifecycle(Lifecycle::Stopped) => (
                "RDB-LOG-0002",
                "server stopped",
                Component::Server,
                Level::INFO,
            ),
            Self::Lifecycle(Lifecycle::Failed) => (
                "RDB-LOG-0003",
                "server stopped without a clean boundary",
                Component::Server,
                Level::ERROR,
            ),
            Self::ReloadUnavailable => (
                "RDB-LOG-0100",
                "configuration reload file unavailable; previous configuration remains active",
                Component::Configuration,
                Level::WARN,
            ),
            Self::ReloadRejected { .. } => (
                "RDB-LOG-0101",
                "configuration reload rejected; previous configuration remains active",
                Component::Configuration,
                Level::WARN,
            ),
            Self::ReloadApplied { .. } => (
                "RDB-LOG-0102",
                "configuration reload applied",
                Component::Configuration,
                Level::INFO,
            ),
            Self::Provider(Some(_)) => (
                "RDB-LOG-0200",
                "exact provider process accounting",
                Component::Projection,
                Level::DEBUG,
            ),
            Self::Provider(None) => (
                "RDB-LOG-0201",
                "exact provider process accounting unavailable",
                Component::Projection,
                Level::WARN,
            ),
            Self::WorkerUnavailable(component) => (
                "RDB-LOG-0300",
                "background worker unavailable",
                *component,
                Level::WARN,
            ),
        }
    }

    pub(super) fn attributes(&self) -> Value {
        match self {
            Self::ExportState { signal, failure } => {
                json!({"signal":signal.name(),"sink":"otlp","reason":failure.map_or("none",|failure|failure.labels().1),"available":failure.is_none()})
            }
            Self::SinkState {
                destination,
                failed,
            } => {
                json!({"sink": destination.as_str(), "available": !failed, "fix": "check_collector_permissions_and_capacity"})
            }
            Self::Diagnostic(snapshot) => json!({"evidence": snapshot.render()}),
            Self::ShutdownProgress {
                stage,
                complete,
                elapsed_us,
            } => {
                let stage = crate::process_graph::PRODUCTION_SHUTDOWN_STAGE_LABELS_V1
                    .get(*stage)
                    .copied()
                    .unwrap_or("unknown");
                let phase = if *complete { "complete" } else { "begin" };
                json!({"evidence": format!("riffdb-shutdown-progress-v1\tstage={stage}\tphase={phase}\telapsed_us={elapsed_us}")})
            }
            Self::StorageRelease {
                complete,
                elapsed_us,
            } => {
                let phase = if *complete { "complete" } else { "begin" };
                json!({"evidence": format!("riffdb-shutdown-progress-v1\tstage=graph_storage_release\tphase={phase}\telapsed_us={elapsed_us}")})
            }
            Self::StartupSelection(session) => {
                json!({"bounded_dirty": session.bounded_dirty_startup_path(), "decline": session.clean_close_declined_reason()})
            }
            Self::TransportReloadRejected { material } => {
                json!({"cause": if *material { "tls_material" } else { "tls_configuration" }, "retained_previous": true, "fix": "correct_protected_tls_configuration"})
            }
            Self::TransportRenewalFailed => {
                json!({"cause": "tls_auto_issue_renewal", "retained_previous": true, "retry": true, "fix": "restore_auto_issue_ca_or_reissue_leaf_and_ca_together"})
            }
            Self::RuntimeStopped(reason) => json!({"cause": format!("{reason:?}")}),
            Self::ArchiveUnavailable(name) => {
                json!({"archive": name.as_str(), "cause": "source_unavailable"})
            }
            #[cfg(feature = "test-fixtures")]
            Self::MaintenanceDrainFailure => json!({"joined": false}),
            Self::ArchiveFailure { name, error } => {
                json!({"archive": name.as_str(), "cause": error.to_string()})
            }
            Self::ArchiveFormatRefused { name, refusal } => {
                format_refusal_attributes(("archive", name.as_str()), "archive_extension", *refusal)
            }
            Self::RecoveryArchiveFaultMasked {
                backup,
                archive,
                configured,
                fault,
            } => json!({
                "backup": backup.as_str(),
                "archive": archive.as_str(),
                "configured": configured,
                "fault": fault,
                "outcome": "authorization_denied",
            }),
            Self::RecoveryFormatRefused { backup, refusal } => format_refusal_attributes(
                ("backup", backup.as_str()),
                "recovery_restore_unauthorized",
                *refusal,
            ),
            Self::OutboxArchiveUnavailable { error } => {
                use riffdb_outbox::LocalArchiveError;
                let (cause, fix) = match error {
                    LocalArchiveError::UnsafePath => (
                        "unsafe_directory_custody",
                        "require_owned_0700_directory_and_0600_archive_files",
                    ),
                    LocalArchiveError::UnsupportedPlatform => {
                        ("unsupported_platform", "run_on_supported_linux_filesystem")
                    }
                    LocalArchiveError::Binding => (
                        "database_binding_mismatch",
                        "use_disjoint_outbox_directory_per_database",
                    ),
                    LocalArchiveError::Quota => (
                        "quota_exhausted",
                        "increase_quota_encoded_bytes_or_drain_archive",
                    ),
                    LocalArchiveError::Integrity => (
                        "archive_integrity_failed",
                        "inspect_and_replace_corrupt_outbox_archive",
                    ),
                    LocalArchiveError::Unavailable => (
                        "archive_unavailable",
                        "verify_outbox_directory_exists_and_is_writable",
                    ),
                };
                json!({"cause": cause, "fix": fix})
            }
            Self::PromotionAbandonedMigration {
                operations,
                stages_discarded,
                dropped_cutover_operation_id,
                dropped_cutover_candidate_bundle_hash,
            } => {
                let mut payload = json!({
                    "operations": operations,
                    "follower_stages_discarded": stages_discarded,
                    "fix": "reapply_the_contract_migration_where_this_release_supports_it_on_a_promoted_primary"
                });
                if let Some(map) = payload.as_object_mut() {
                    if let Some(op_id) = dropped_cutover_operation_id {
                        map.insert("dropped_cutover_operation_id".to_owned(), json!(op_id));
                    }
                    if let Some(hash) = dropped_cutover_candidate_bundle_hash {
                        map.insert(
                            "dropped_cutover_candidate_bundle_hash".to_owned(),
                            json!(hash),
                        );
                    }
                }
                payload
            }
            Self::PromotionReceiptMissing => {
                json!({"reason": "promotion_receipt_missing", "fix": "restore_the_promotion_receipt_or_acknowledge_its_loss"})
            }
            Self::FollowerBehindEpochStep { attempts } => {
                json!({"reason": "source_refuses_follower_behind_epoch_step", "attempts": attempts, "retry": true, "fix": "check_that_the_source_is_the_current_designated_primary_and_reachable"})
            }
            Self::FollowerSourceRefusing {
                reason,
                refusing_for,
                retry,
            } => json!({
                "reason": reason.as_str(),
                "refusing_for_ms": duration_ms(*refusing_for),
                "retry": retry,
                "fix": reason.fix(),
            }),
            Self::FollowerSourceAccepted {
                reason,
                refused_for,
            } => json!({
                "reason": reason.as_str(),
                "refused_for_ms": duration_ms(*refused_for),
            }),
            Self::RetentionRefused { site, kind } => {
                json!({"diagnostic": crate::retention_worker::format_retention_refusal(*site, *kind)})
            }
            Self::StorageCapacityRefused { database, reason } => {
                json!({"database_alias": database.as_str(), "reason": reason.as_str()})
            }
            Self::MemberRegistrationRefused { node_id, reason } => {
                let (reason, fix) = crate::member_registration_log::describe(*reason);
                json!({"node_id": node_id, "reason": reason, "retry": true, "fix": fix})
            }
            Self::MemberStreamOpened {
                node_id,
                phase,
                suppressed,
            } => json!({"node_id": node_id, "phase": phase, "suppressed": suppressed}),
            Self::MemberStreamEnded {
                node_id,
                phase,
                reason,
                suppressed,
            } => json!({
                "node_id": node_id,
                "phase": phase,
                "reason": reason,
                "suppressed": suppressed,
            }),
            Self::FollowerCutoverPrepareRefused {
                operation_id,
                attempt,
                reason,
            } => json!({
                "finding": "cutover_prepare_refused",
                "operation_id": operation_id.to_string(),
                "attempt": attempt,
                "reason": reason,
            }),
            Self::FollowerUnheldCutoverAbandoned {
                operation_id,
                attempt,
            } => json!({
                "finding": "unheld_cutover_abandoned",
                "operation_id": operation_id.to_string(),
                "attempt": attempt,
            }),
            Self::Failure(error) => {
                use crate::daemon::DaemonError;
                let mut attributes = json!({"cause": error.kind()});
                if let DaemonError::Config(source) = error {
                    // A configuration refused after logging started (such as
                    // a control store without its control plane) carries the
                    // same bounded,
                    // value-redacted diagnostic an unlogged start prints, so
                    // the operator sees its cause and remedy.
                    attributes["refusal"] = json!(format!("RDB-CONFIG-0001: {source}"));
                }
                if let DaemonError::GraphBuild(source) = error {
                    attributes["class"] = json!(source.class());
                }
                if let DaemonError::Startup(crate::startup::RedbStartupError::Storage(source)) =
                    error
                {
                    attributes["class"] = json!(format!("{:?}", source.kind()));
                    if let Some(remedy) = source.remedy() {
                        attributes["remedy"] = json!(remedy.as_str());
                        attributes["fix"] = json!(remedy.fix());
                        attributes["diagnostic"] = json!(remedy.safe_message());
                    }
                }
                if let DaemonError::Startup(crate::startup::RedbStartupError::Format(refusal)) =
                    error
                {
                    // The same typed refusal an unlogged start prints: manifest
                    // identities, bounded action metadata and static guidance
                    // naming the next step, with no path or stored value.
                    attributes["refusal"] = json!(format!("RDB-FORMAT-0101: {refusal}"));
                    // ADR-0401 decision 2: a store a newer release wrote also
                    // names its closed remedy, fix token and diagnostic.
                    if let Some(remedy) = refusal.newer_release_remedy() {
                        attributes["remedy"] = json!(remedy.as_str());
                        attributes["fix"] = json!(remedy.fix());
                        attributes["diagnostic"] = json!(remedy.safe_message());
                    }
                }
                if let DaemonError::MaintenanceStorage(source) = error {
                    let origin = crate::daemon::MaintenanceStartupOrigin::BackupRootDirectory;
                    attributes["class"] = json!(format!("{:?}", source.kind()));
                    attributes["setting"] = json!(origin.setting());
                    attributes["origin"] = json!(origin.as_str());
                    attributes["fix"] = json!(origin.fix(source.kind()));
                }
                if let DaemonError::MaintenanceStorageStartup {
                    source,
                    database_alias,
                    origin,
                } = error
                {
                    attributes["class"] = json!(format!("{:?}", source.kind()));
                    attributes["setting"] = json!(origin.setting());
                    attributes["origin"] = json!(origin.as_str());
                    if let Some(alias) = database_alias {
                        attributes["database_alias"] = json!(alias.as_str());
                    }
                    attributes["fix"] = json!(origin.fix(source.kind()));
                }
                attributes
            }
            Self::ReloadUnavailable => {
                json!({"cause": "config_file_unavailable", "retained_previous": true, "fix": "restore_protected_configuration_file"})
            }
            Self::ReloadRejected { reason, database } => {
                let fix = match reason {
                    InventoryReloadError::RetainedDatabaseChanged
                    | InventoryReloadError::ProcessGlobalChanged
                    | InventoryReloadError::IncompatibleMode => {
                        "restart_server_to_apply_configuration"
                    }
                    InventoryReloadError::DeprovisionBusy => "wait_for_maintenance_to_complete",
                    _ => "correct_configuration_and_retry",
                };
                let mut attributes = json!({"cause": reason.kind(), "retained_previous": true, "fix": fix,
                "setting_role": match reason {
                    InventoryReloadError::RetainedDatabaseChanged => "database_configuration",
                    InventoryReloadError::ProcessGlobalChanged => "server_configuration",
                    _ => "configuration_document",
                }});
                if let Some(alias) = database {
                    attributes["database_alias"] = json!(alias.as_str());
                }
                // AFC-015: the same typed refusal a start prints, naming both
                // identities, the action and its fix, and no path or value.
                if let InventoryReloadError::UnsupportedFormat { refusal, .. } = reason {
                    attributes["refusal"] = json!(format!("RDB-FORMAT-0101: {refusal}"));
                    if let Some(remedy) = refusal.newer_release_remedy() {
                        attributes["remedy"] = json!(remedy.as_str());
                        attributes["fix"] = json!(remedy.fix());
                        attributes["diagnostic"] = json!(remedy.safe_message());
                    }
                }
                attributes
            }
            Self::ReloadApplied { added, removed } => {
                json!({"added_databases": added, "removed_databases": removed})
            }
            Self::Provider(None) => json!({"available": false}),
            Self::Provider(Some(s)) => json!({
                "available": true, "limit_bytes": EXACT_PROVIDER_BUDGET_BYTES,
                "fixed_owner_bytes": s.fixed_owner_bytes, "owned_bytes": s.owned_bytes,
                "reserved_bytes": s.reserved_bytes, "reserved_work": s.reservations,
                "allocations": s.allocations, "released_allocations": s.released_allocations,
                "active_owners": s.active_owners, "retiring_owners": s.retiring_owners,
                "pinned_owners": s.pinned_owners, "pins": s.pins,
                "released_owners": s.released_owners,
            }),
            _ => json!({}),
        }
    }
}

/// The enum and domain types are the redaction boundary, before any subscriber.
pub(crate) fn emit(event: OperationalEvent<'_>) {
    let (code, message, component, level) = event.description();
    let attributes = event.attributes().to_string();
    macro_rules! record {
        ($level:expr) => {
            tracing::event!(target: TARGET, $level,
                event_code = code, component = component.name(), message = message,
                attributes_json = attributes.as_str())
        }
    }
    match level {
        Level::ERROR => record!(Level::ERROR),
        Level::WARN => record!(Level::WARN),
        Level::INFO => record!(Level::INFO),
        Level::DEBUG => record!(Level::DEBUG),
        Level::TRACE => record!(Level::TRACE),
    }
}

/// A bounded duration in whole milliseconds.
fn duration_ms(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The bounded attributes of a format refusal record: the operator-named
/// archive or backup, both identities, the remedy and its fix token, and no
/// path or stored value.
fn format_refusal_attributes(
    (key, name): (&str, &str),
    cause: &str,
    refusal: riffdb_storage_api::DurableFormatPreflightError,
) -> serde_json::Value {
    let identity = |identity: riffdb_storage_api::DurableFormatIdentity| {
        format!(
            "alpha-{}.{}",
            identity.epoch().get(),
            identity.writer().get()
        )
    };
    let remedy = refusal.remedy();
    let mut attributes = json!({
        "cause": cause,
        "code": "RDB-FORMAT-0101",
        "reason": "unsupported_format",
        "retained": identity(refusal.current()),
        "binary": identity(refusal.binary()),
        "action": remedy.as_str(),
        "fix": remedy.fix(),
        "refusal": format!("RDB-FORMAT-0101: {refusal}"),
    });
    attributes[key] = json!(name);
    attributes
}
