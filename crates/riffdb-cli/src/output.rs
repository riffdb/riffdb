use std::io::{self, Write};
use std::process::ExitCode;

use riffdb_client_rust::{
    ApplicationError, ClientError, ContractMigrationOperationId, DetailsFreeStatus,
    OfflineMaintenanceOperationId, PublicError, PublicErrorDetails, RecoveryAction,
    ValidationPathSegment, v1,
};
use riffdb_diagnostics::AuthoringDiagnostics;
use riffdb_types::ApplicationInstallationCampaignId;
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::ser::{Error as _, SerializeMap, SerializeSeq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::cli::OutputMode;
use crate::config_diagnostics::{ConfigurationDiagnostic, OperatorDiagnostic};
use crate::value::{LowerHex, OutputRecord, OutputValue, PaddedBytes, UuidText, format_uuid};

pub(crate) const MAX_OUTPUT_BYTES: usize = 4_194_304;
const OUTPUT_SCHEMA: &str = "riffdb.cli.output/v1";
#[cfg(test)]
const OUTPUT_TOO_LARGE: &[u8] =
    b"contract.validate: output_too_large: output exceeds the CLI limit\n";
#[cfg(test)]
const OUTPUT_RENDER_FAILED: &[u8] =
    b"contract.validate: output_render_failed: output rendering failed\n";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommandIdentity {
    SagaStart,
    SagaGet,
    SagaAwait,
    SagaCancel,
    SagaResume,
    SagaAbandon,
    LocalArchiveInspect,
    ProjectInit,
    ProjectPush,
    ProjectGenerate,
    AgentInit,
    ProjectStatus,
    ProjectDiff,
    ApplicationConformance,
    ApplicationLock,
    ApplicationInstall,
    ApplicationInstallation,
    ApplicationDeploy,
    ApplicationBindDevRole,
    MigrationPlan,
    MigrationCheck,
    MigrationApply,
    MigrationStatus,
    MigrationPause,
    MigrationResume,
    MigrationAbort,
    MigrationOperation,
    ContractValidate,
    ContractExplain,
    ContractDeploy,
    ContractRetireBefore,
    CommandExecute,
    CommandRun,
    CommandBatch,
    CommandOutcome,
    EntityGet,
    CommitShow,
    EventDescribe,
    EventReplay,
    EventTail,
    EventConsume,
    EventAck,
    EventNack,
    EventSeek,
    EventRetire,
    EventStatus,
    ContextualNext,
    ContextualAck,
    ContextualNack,
    ContextualStatus,
    ContextualReact,
    ProjectionQuery,
    QueryDescribe,
    QueryCheck,
    QueryExplain,
    QueryRun,
    QueryRunNamed,
    QueryProjected,
    QueryWatch,
    QueryDeploy,
    QueryModule,
    QueryRepl,
    QueryInspectVector,
    RoleCheck,
    RoleDescribe,
    RoleBind,
    RoleRevoke,
    CapabilityBootstrap,
    CapabilityCreate,
    CapabilityRevoke,
    CapabilityList,
    CapabilityShow,
    CapabilityRotate,
    FollowerRegister,
    FollowerRetire,
    FollowerFencePrimary,
    FollowerPromote,
    FollowerStatus,
    FollowerFailover,
    FollowerSwitchover,
    FollowerAcknowledgeReceiptLoss,
    FollowerRebootstrap,
    ClusterInit,
    ClusterStatus,
    ClusterPolicy,
    ClusterMemberAdd,
    ClusterMemberPromote,
    ClusterMemberRemove,
    ClusterMemberReplace,
    ClusterPromote,
    ClusterSwitchover,
    ServerHealth,
    BackupCreate,
    BackupRestore,
    BackupRetire,
    BackupOperation,
    ExportStart,
    ExportPage,
    ExportStatus,
    ExportCancel,
    ReimportStart,
    ReimportPage,
    ReimportStatus,
    ReimportCancel,
    StorageRestore,
    StorageScrub,
    StoragePreflight,
    StorageCompact,
    RetentionStatus,
    RetentionHoldAdd,
    RetentionHoldRemove,
    RetentionProjectionDetach,
    RetentionProjectionReattach,
    RetentionPrune,
    DemoBudget,
    TelemetrySummarize,
    TlsIssue,
}

impl CommandIdentity {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::SagaStart => "saga.start",
            Self::SagaGet => "saga.get",
            Self::SagaAwait => "saga.await",
            Self::SagaCancel => "saga.cancel",
            Self::SagaResume => "saga.resume",
            Self::SagaAbandon => "saga.abandon",
            Self::LocalArchiveInspect => "outbox.archive.inspect",
            Self::TelemetrySummarize => "telemetry.summarize",
            Self::TlsIssue => "tls.issue",
            Self::ProjectInit => "project.init",
            Self::ProjectPush => "project.push",
            Self::ProjectGenerate => "project.generate",
            Self::AgentInit => "agent.init",
            Self::ProjectStatus => "project.status",
            Self::ProjectDiff => "project.diff",
            Self::ApplicationConformance => "application.conformance",
            Self::ApplicationLock => "application.lock",
            Self::ApplicationInstall => "application.install",
            Self::ApplicationInstallation => "application.installation",
            Self::ApplicationDeploy => "application.deploy",
            Self::ApplicationBindDevRole => "application.bind_dev_role",
            Self::MigrationPlan => "migration.plan",
            Self::MigrationCheck => "migration.check",
            Self::MigrationApply => "migration.apply",
            Self::MigrationStatus => "migration.status",
            Self::MigrationPause => "migration.pause",
            Self::MigrationResume => "migration.resume",
            Self::MigrationAbort => "migration.abort",
            Self::MigrationOperation => "migration.operation",
            Self::ContractValidate => "contract.validate",
            Self::ContractExplain => "contract.explain",
            Self::ContractDeploy => "contract.deploy",
            Self::ContractRetireBefore => "contract.retire_before",
            Self::CommandExecute => "command.execute",
            Self::CommandRun => "command.run",
            Self::CommandBatch => "command.batch",
            Self::CommandOutcome => "command.outcome",
            Self::EntityGet => "entity.get",
            Self::CommitShow => "commit.show",
            Self::EventDescribe => "event.describe",
            Self::EventReplay => "event.replay",
            Self::EventTail => "event.tail",
            Self::EventConsume => "event.consume",
            Self::EventAck => "event.ack",
            Self::EventNack => "event.nack",
            Self::EventSeek => "event.seek",
            Self::EventRetire => "event.retire",
            Self::EventStatus => "event.status",
            Self::ContextualNext => "contextual.next",
            Self::ContextualAck => "contextual.ack",
            Self::ContextualNack => "contextual.nack",
            Self::ContextualStatus => "contextual.status",
            Self::ContextualReact => "contextual.react",
            Self::ProjectionQuery => "projection.query",
            Self::QueryDescribe => "query.describe",
            Self::QueryCheck => "query.check",
            Self::QueryExplain => "query.explain",
            Self::QueryRun => "query.run",
            Self::QueryRunNamed => "query.run_named",
            Self::QueryProjected => "query.projected",
            Self::QueryWatch => "query.watch",
            Self::QueryDeploy => "query.deploy",
            Self::QueryModule => "query.module",
            Self::QueryRepl => "query.repl",
            Self::QueryInspectVector => "query.inspect_vector",
            Self::RoleCheck => "role.check",
            Self::RoleDescribe => "role.describe",
            Self::RoleBind => "role.bind",
            Self::RoleRevoke => "role.revoke",
            Self::CapabilityBootstrap => "capability.bootstrap",
            Self::CapabilityCreate => "capability.create",
            Self::CapabilityRevoke => "capability.revoke",
            Self::CapabilityList => "capability.list",
            Self::CapabilityShow => "capability.show",
            Self::CapabilityRotate => "capability.rotate",
            Self::FollowerRegister => "follower.register",
            Self::FollowerRetire => "follower.retire",
            Self::FollowerFencePrimary => "follower.fence-primary",
            Self::FollowerPromote => "follower.promote",
            Self::FollowerStatus => "follower.status",
            Self::FollowerFailover => "follower.failover",
            Self::FollowerSwitchover => "follower.switchover",
            Self::FollowerAcknowledgeReceiptLoss => "follower.acknowledge-receipt-loss",
            Self::FollowerRebootstrap => "follower.rebootstrap",
            Self::ClusterInit => "cluster.init",
            Self::ClusterStatus => "cluster.status",
            Self::ClusterPolicy => "cluster.policy",
            Self::ClusterMemberAdd => "cluster.member.add",
            Self::ClusterMemberPromote => "cluster.member.promote",
            Self::ClusterMemberRemove => "cluster.member.remove",
            Self::ClusterMemberReplace => "cluster.member.replace",
            Self::ClusterPromote => "cluster.promote",
            Self::ClusterSwitchover => "cluster.switchover",
            Self::ServerHealth => "server.health",
            Self::BackupCreate => "backup.create",
            Self::BackupRestore => "backup.restore",
            Self::BackupRetire => "backup.retire",
            Self::BackupOperation => "backup.operation",
            Self::ExportStart => "export.start",
            Self::ExportPage => "export.page",
            Self::ExportStatus => "export.status",
            Self::ExportCancel => "export.cancel",
            Self::ReimportStart => "reimport.start",
            Self::ReimportPage => "reimport.page",
            Self::ReimportStatus => "reimport.status",
            Self::ReimportCancel => "reimport.cancel",
            Self::StorageRestore => "storage.restore",
            Self::StorageScrub => "storage.scrub",
            Self::StoragePreflight => "storage.preflight",
            Self::StorageCompact => "storage.compact",
            Self::RetentionStatus => "retention.status",
            Self::RetentionHoldAdd => "retention.hold.add",
            Self::RetentionHoldRemove => "retention.hold.remove",
            Self::RetentionProjectionDetach => "retention.projection_detach",
            Self::RetentionProjectionReattach => "retention.projection_reattach",
            Self::RetentionPrune => "retention.prune",
            Self::DemoBudget => "demo.budget",
        }
    }
}

pub(crate) struct Terminal {
    command: CommandIdentity,
    json: Result<Vec<u8>, RenderFailure>,
    authoring_v2: Option<Result<Vec<u8>, RenderFailure>>,
    diagnostics: Vec<OperatorDiagnostic>,
    diagnostic_source_applied: bool,
    human: Result<String, RenderFailure>,
    failed: bool,
    exit: u8,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RenderFailure {
    TooLarge,
    Failed,
}

pub(crate) fn success<T: Serialize>(
    command: CommandIdentity,
    status: &str,
    result: &T,
) -> Terminal {
    let mut terminal = Terminal::new(command, true, result, String::new(), false, 0);
    terminal.human = terminal
        .json
        .as_deref()
        .map_err(|failure| *failure)
        .and_then(|json| render_human_success(command, status, json));
    terminal
}

/// A success whose human rendering prints `status` and then one line per
/// entry of `lines`, such as one answer per acknowledged lease (`ADR-0421`).
pub(crate) fn success_lines<T: Serialize>(
    command: CommandIdentity,
    status: &str,
    result: &T,
    lines: &[String],
) -> Terminal {
    let mut human = format!("{}: {status}", command.as_str());
    for line in lines {
        human.push('\n');
        human.push_str(line);
    }
    Terminal::new(command, true, result, human, false, 0)
}

#[derive(Serialize)]
struct DomainError<'a, T: Serialize> {
    #[serde(rename = "type")]
    kind: &'static str,
    code: &'a str,
    message: &'a str,
    details: &'a T,
}

const fn domain_failure_message(code: &str) -> &'static str {
    match code.as_bytes() {
        b"invalid_syntax" => "contract source contains syntax diagnostics",
        b"invalid_semantic" => "contract source contains semantic diagnostics",
        b"incompatible_candidate" => "contract candidate is incompatible with the active contract",
        b"migration_required" => "contract deployment requires a migration",
        b"expected_version_mismatch" => {
            "active contract version does not match the expected version"
        }
        b"bundle_conflict" => "contract bundle conflicts with the active deployment",
        b"expected_application_identity_mismatch" => {
            "application identity does not match the expected identity"
        }
        b"locked_contract_invalid" => "the server rejected the locked contract during deployment",
        b"locked_contract_incompatible" => {
            "the locked contract is incompatible with the active lineage"
        }
        b"locked_contract_requires_migration" => {
            "the locked contract requires a migration from the active lineage"
        }
        b"active_contract_mismatch" => "the selected database has a different active contract",
        b"contract_bundle_conflict" => {
            "the locked contract identity conflicts with retained catalog state"
        }
        b"query_module_version_conflict" => {
            "the locked query module version conflicts with retained state"
        }
        b"query_module_contract_unavailable" => "the locked query module contract is unavailable",
        b"reactive_module_version_conflict" => {
            "the locked reactive module version conflicts with retained state"
        }
        b"reactive_module_contract_unavailable" => {
            "the locked reactive module contract is unavailable"
        }
        b"reactive_module_query_module_unavailable" => {
            "an exact query module required by the locked reactive module is unavailable"
        }
        b"wait_timed_out" => "projection wait timed out before reaching the required frontier",
        b"degraded" => "projection is degraded",
        b"invalid" => "request or target state is invalid",
        b"lagging" => "projection is lagging behind the required frontier",
        b"building" => "projection is still building",
        b"rebuilding" => "projection is rebuilding",
        b"bootstrap_conflict" => {
            "capability bootstrap has already been completed with different parameters"
        }
        b"capability_id_conflict" => {
            "capability identifier already exists with different parameters"
        }
        b"capability_not_found" => "capability was not found",
        b"maintenance_failed_closed" => {
            "the maintenance operation failed closed without claiming success"
        }
        b"unsupported_format" => {
            "another release's format wrote the backup or archive; nothing was staged or replaced"
        }
        b"maintenance_busy" => {
            "another maintenance operation or role change holds database custody"
        }
        _ => "command failed with a domain error",
    }
}

pub(crate) fn domain_failure<T: Serialize>(
    command: CommandIdentity,
    code: &'static str,
    details: &T,
) -> Terminal {
    let message = domain_failure_message(code);
    let human = format!("{}: {code}: {message}", command.as_str());
    domain_failure_with_human(command, code, details, human)
}

fn domain_failure_with_human<T: Serialize>(
    command: CommandIdentity,
    code: &'static str,
    details: &T,
    human: String,
) -> Terminal {
    let message = domain_failure_message(code);
    Terminal::new(
        command,
        false,
        &DomainError {
            kind: "domain",
            code,
            message,
            details,
        },
        human,
        true,
        1,
    )
}

pub(crate) fn local_error(
    command: CommandIdentity,
    code: &'static str,
    message: &'static str,
) -> Terminal {
    error_with_exit(command, &LocalError { code, message }, code, message, 2)
}

pub(crate) fn local_error_with_hint(
    command: CommandIdentity,
    code: &'static str,
    message: &'static str,
    hint: Option<&str>,
) -> Terminal {
    let human = match hint {
        Some(hint) => format!("{}: {code}: {message} ({hint})", command.as_str()),
        None => format!("{}: {code}: {message}", command.as_str()),
    };
    Terminal::new(
        command,
        false,
        &LocalError { code, message },
        human,
        true,
        2,
    )
}

pub(crate) fn authoring_error(
    command: CommandIdentity,
    diagnostics: &AuthoringDiagnostics,
) -> Terminal {
    let json = diagnostics
        .render_json()
        .map(String::into_bytes)
        .map_err(|_| RenderFailure::Failed);
    let human = diagnostics
        .render_human()
        .map_err(|_| RenderFailure::Failed);
    Terminal {
        command,
        json,
        diagnostics: Vec::new(),
        diagnostic_source_applied: false,
        authoring_v2: Some(
            diagnostics
                .render_json_v2()
                .map(String::into_bytes)
                .map_err(|_| RenderFailure::Failed),
        ),
        human,
        failed: true,
        exit: 2,
    }
}

pub(crate) fn local_error_with<T: Serialize>(
    command: CommandIdentity,
    error: &T,
    code: &'static str,
    message: &'static str,
    exit: u8,
) -> Terminal {
    error_with_exit(command, error, code, message, exit)
}

/// A structured local error whose human line also carries `detail`, for a
/// refusal whose remedy depends on caller-supplied values.
pub(crate) fn local_error_with_detail<T: Serialize>(
    command: CommandIdentity,
    error: &T,
    code: &'static str,
    message: &'static str,
    detail: &str,
) -> Terminal {
    Terminal::new(
        command,
        false,
        error,
        format!("{}: {code}: {message} ({detail})", command.as_str()),
        true,
        2,
    )
}

pub(crate) fn uncertain(
    command: CommandIdentity,
    code: &'static str,
    message: &'static str,
    recovery_action: &'static str,
    capability_id: Option<&[u8]>,
) -> Terminal {
    let id = capability_id.and_then(format_uuid);
    let error = UncertainError {
        code,
        message,
        recovery_action,
        capability_id: id.as_deref(),
    };
    error_with_exit(command, &error, code, message, 3)
}

/// An uncertain outcome whose human line also names the retained recovery
/// input. The v1 error bytes are exactly those of [`uncertain`].
pub(crate) fn uncertain_with_recovery_hint(
    command: CommandIdentity,
    code: &'static str,
    message: &'static str,
    recovery_action: &'static str,
    capability_id: Option<&[u8]>,
    hint: &str,
) -> Terminal {
    let id = capability_id.and_then(format_uuid);
    let error = UncertainError {
        code,
        message,
        recovery_action,
        capability_id: id.as_deref(),
    };
    Terminal::new(
        command,
        false,
        &error,
        format!("{}: {code}: {message} ({hint})", command.as_str()),
        true,
        3,
    )
}

pub(crate) fn maintenance_uncertain(
    command: CommandIdentity,
    operation_id: OfflineMaintenanceOperationId,
) -> Terminal {
    let operation_id = operation_id.to_string();
    error_with_exit(
        command,
        &MaintenanceUncertainError {
            code: "outcome_unknown",
            message: "the maintenance operation outcome remains unknown",
            recovery_action: "poll_maintenance_operation",
            operation_id: &operation_id,
        },
        "outcome_unknown",
        "the maintenance operation outcome remains unknown",
        3,
    )
}

pub(crate) fn migration_uncertain(
    command: CommandIdentity,
    operation_id: ContractMigrationOperationId,
) -> Terminal {
    let operation_id = operation_id.to_string();
    error_with_exit(
        command,
        &MaintenanceUncertainError {
            code: "outcome_unknown",
            message: "the migration operation outcome remains unknown",
            recovery_action: "poll_migration_operation_after_database_reopens",
            operation_id: &operation_id,
        },
        "outcome_unknown",
        "the migration operation outcome remains unknown",
        3,
    )
}

pub(crate) fn installation_uncertain(
    command: CommandIdentity,
    campaign_id: ApplicationInstallationCampaignId,
) -> Terminal {
    let campaign_id = campaign_id.to_string();
    error_with_exit(
        command,
        &InstallationUncertainError {
            kind: "uncertain",
            code: "outcome_unknown",
            message: "the installation campaign outcome remains unknown",
            recovery_action: "observe_application_installation",
            campaign_id: &campaign_id,
        },
        "outcome_unknown",
        "the installation campaign outcome remains unknown",
        3,
    )
}

pub(crate) fn follower_switchover_uncertain(
    stage: &'static str,
    fence_operation_id: &[u8; 16],
    operation_id: &[u8; 16],
) -> Terminal {
    let Some(fence_operation_id) = format_uuid(fence_operation_id) else {
        return rendering_failure(CommandIdentity::FollowerSwitchover);
    };
    let Some(operation_id) = format_uuid(operation_id) else {
        return rendering_failure(CommandIdentity::FollowerSwitchover);
    };
    error_with_exit(
        CommandIdentity::FollowerSwitchover,
        &FollowerFailoverUncertainError {
            kind: "uncertain",
            code: "outcome_unknown",
            message: "the lossless switchover outcome remains unknown",
            recovery_action: "retry_with_same_operation_ids",
            stage,
            fence_operation_id: &fence_operation_id,
            operation_id: &operation_id,
        },
        "outcome_unknown",
        "the lossless switchover outcome remains unknown",
        3,
    )
}

pub(crate) fn follower_failover_uncertain(
    stage: &'static str,
    fence_operation_id: &[u8; 16],
    operation_id: &[u8; 16],
) -> Terminal {
    let Some(fence_operation_id) = format_uuid(fence_operation_id) else {
        return rendering_failure(CommandIdentity::FollowerFailover);
    };
    let Some(operation_id) = format_uuid(operation_id) else {
        return rendering_failure(CommandIdentity::FollowerFailover);
    };
    error_with_exit(
        CommandIdentity::FollowerFailover,
        &FollowerFailoverUncertainError {
            kind: "uncertain",
            code: "outcome_unknown",
            message: "the failover cutover outcome remains unknown",
            recovery_action: "retry_with_same_operation_ids",
            stage,
            fence_operation_id: &fence_operation_id,
            operation_id: &operation_id,
        },
        "outcome_unknown",
        "the failover cutover outcome remains unknown",
        3,
    )
}

pub(crate) fn client_error(command: CommandIdentity, error: &ClientError) -> Terminal {
    match error {
        ClientError::Public(error) => public_error(command, error),
        ClientError::Application(error) => application_error(command, error),
        ClientError::OutcomeUnknown(_) => uncertain(
            command,
            "outcome_unknown",
            "the command outcome remains unknown",
            "resolve_with_same_idempotency_key",
            None,
        ),
        ClientError::Protocol(failure)
            if failure.kind()
                == riffdb_client_rust::ProtocolFailureKind::OutcomeRecoveryUnsupported =>
        {
            uncertain(
                command,
                "outcome_recovery_unsupported",
                riffdb_client_rust::OUTCOME_RECOVERY_UNSUPPORTED,
                "contact_operator",
                None,
            )
        }
        ClientError::DetailsFree(status) => {
            let (code, message) = match status {
                DetailsFreeStatus::Unauthenticated => {
                    ("authentication_failed", "authentication failed")
                }
                DetailsFreeStatus::Cancelled => ("request_cancelled", "request was cancelled"),
                DetailsFreeStatus::DeadlineExceeded => {
                    ("request_deadline_elapsed", "request deadline elapsed")
                }
                DetailsFreeStatus::ResponseTooLarge => {
                    ("response_too_large", "response exceeds the service limit")
                }
                DetailsFreeStatus::EmergencyInternal => {
                    ("internal_failure", "an internal error occurred")
                }
                DetailsFreeStatus::TransportUnavailable => {
                    ("transport_unavailable", "the gRPC transport is unavailable")
                }
            };
            let human = if command == CommandIdentity::CapabilityBootstrap
                && matches!(status, DetailsFreeStatus::Unauthenticated)
            {
                format!(
                    "{}: {code}: {message} (capability bootstrap requires a loopback connection such as 127.0.0.1 or ::1 and matching bootstrap capability keys)",
                    command.as_str()
                )
            } else {
                format!("{}: {code}: {message}", command.as_str())
            };
            Terminal::new(
                command,
                false,
                &ClientErrorDto { code, message },
                human,
                true,
                1,
            )
        }
        ClientError::Protocol(_) => error_with_exit(
            command,
            &ClientErrorDto {
                code: "protocol_failure",
                message: "the RiffDB gRPC peer returned an invalid protocol response",
            },
            "protocol_failure",
            "the RiffDB gRPC peer returned an invalid protocol response",
            1,
        ),
        ClientError::IdentifierGeneration(_) => error_with_exit(
            command,
            &ClientErrorDto {
                code: "identifier_generation_failed",
                message: "request identifier generation failed",
            },
            "identifier_generation_failed",
            "request identifier generation failed",
            1,
        ),
        ClientError::ConnectionFailure => error_with_exit(
            command,
            &ClientErrorDto {
                code: "connection_failed",
                message: "the gRPC channel could not connect",
            },
            "connection_failed",
            "the gRPC channel could not connect",
            1,
        ),
        ClientError::Tls(failure) => error_with_exit(
            command,
            &ClientErrorDto {
                code: "tls_connection_failed",
                message: "the verified TLS channel could not connect",
            },
            "tls_connection_failed",
            "the verified TLS channel could not connect",
            1,
        )
        .with_tls_failure(*failure),
    }
}

/// Emits one local contract explanation as human text and a JSON payload.
pub(crate) fn render_contract_explanation(explanation: String) -> Terminal {
    Terminal::new(
        CommandIdentity::ContractExplain,
        true,
        &ContractExplanationResult {
            explanation: explanation.clone(),
        },
        explanation,
        false,
        0,
    )
}

#[derive(Serialize)]
struct ContractExplanationResult {
    explanation: String,
}

#[cfg(test)]
pub(crate) fn render_contract_validation(response: &v1::ValidateContractResponse) -> Terminal {
    render_contract_validation_with_source(response, None)
}

pub(crate) fn render_contract_validation_with_source(
    response: &v1::ValidateContractResponse,
    source_ctx: Option<(&str, &str)>,
) -> Terminal {
    use v1::validate_contract_response::Result;
    match response.result.as_ref() {
        Some(Result::Valid(_)) => success(
            CommandIdentity::ContractValidate,
            "valid",
            &StatusResult { status: "valid" },
        ),
        Some(Result::Invalid(diagnostics)) => render_compilation_diagnostics_with_source(
            CommandIdentity::ContractValidate,
            diagnostics,
            source_ctx,
        ),
        Some(Result::Candidate(_)) => success(
            CommandIdentity::ContractValidate,
            "candidate",
            &StatusResult {
                status: "candidate",
            },
        ),
        None => rendering_failure(CommandIdentity::ContractValidate),
    }
}

fn line_column_for_byte_offset(source: &str, offset: u32) -> (usize, usize) {
    let target = (offset as usize).min(source.len());
    let mut clamped = target;
    while clamped > 0 && !source.is_char_boundary(clamped) {
        clamped -= 1;
    }
    let prefix = &source[..clamped];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let line_start = prefix.rfind('\n').map_or(0, |index| index + 1);
    let column = prefix[line_start..].chars().count() + 1;
    (line, column)
}

fn append_compilation_diagnostics_human(
    human: &mut String,
    diagnostics: &v1::CompilationDiagnostics,
    source_ctx: Option<(&str, &str)>,
) {
    use std::fmt::Write as _;
    use v1::compilation_diagnostics::Diagnostics;

    const MAX_RENDERED_DIAGNOSTICS: usize = 16;
    const MAX_RENDERED_EXPECTED: usize = 8;

    match diagnostics.diagnostics.as_ref() {
        Some(Diagnostics::Syntax(list)) => {
            for diagnostic in list.diagnostics.iter().take(MAX_RENDERED_DIAGNOSTICS) {
                let _ = write!(human, "\n  {}", diagnostic.code);
                if let Some(span) = diagnostic.span.as_ref() {
                    if let Some((path, source)) = source_ctx {
                        let (line, column) = line_column_for_byte_offset(source, span.start);
                        let _ = write!(human, " --> {path}:{line}:{column}");
                    } else {
                        let _ = write!(human, " [byte {}..{}]", span.start, span.end);
                    }
                }
                let _ = write!(human, ": {}", diagnostic.summary);
                if !diagnostic.expected.is_empty() {
                    let expected: Vec<&str> = diagnostic
                        .expected
                        .iter()
                        .take(MAX_RENDERED_EXPECTED)
                        .map(String::as_str)
                        .collect();
                    let _ = write!(human, "\n    expected: {}", expected.join(", "));
                }
                if let Some(help) = diagnostic.help.as_deref() {
                    let _ = write!(human, "\n    help: {help}");
                }
            }
            if list.diagnostics.len() > MAX_RENDERED_DIAGNOSTICS {
                let omitted = list.diagnostics.len() - MAX_RENDERED_DIAGNOSTICS;
                let _ = write!(human, "\n  ... ({omitted} more diagnostic(s) omitted)");
            }
        }
        Some(Diagnostics::Semantic(list)) => {
            for diagnostic in list.diagnostics.iter().take(MAX_RENDERED_DIAGNOSTICS) {
                let _ = write!(human, "\n  {}", diagnostic.code);
                if let Some(span) = diagnostic.primary_span.as_ref() {
                    if let Some((path, source)) = source_ctx {
                        let (line, column) = line_column_for_byte_offset(source, span.start);
                        let _ = write!(human, " --> {path}:{line}:{column}");
                    } else {
                        let _ = write!(human, " [byte {}..{}]", span.start, span.end);
                    }
                }
                let _ = write!(human, ": {}", diagnostic.summary);
                if let Some(help) = diagnostic.help.as_deref() {
                    let _ = write!(human, "\n    help: {help}");
                }
            }
            if list.diagnostics.len() > MAX_RENDERED_DIAGNOSTICS {
                let omitted = list.diagnostics.len() - MAX_RENDERED_DIAGNOSTICS;
                let _ = write!(human, "\n  ... ({omitted} more diagnostic(s) omitted)");
            }
        }
        None => {}
    }
}

fn format_compilation_diagnostics_human(
    command: CommandIdentity,
    code: &'static str,
    diagnostics: &v1::CompilationDiagnostics,
    source_ctx: Option<(&str, &str)>,
) -> String {
    let mut human = format!(
        "{}: {code}: {}",
        command.as_str(),
        domain_failure_message(code)
    );
    append_compilation_diagnostics_human(&mut human, diagnostics, source_ctx);
    human
}

#[derive(Serialize)]
pub(crate) struct DeployContractIdentity<'a> {
    pub(crate) lineage: &'a str,
    pub(crate) version: u64,
    pub(crate) bundle_hash: String,
}

fn append_deploy_identity_context(
    human: &mut String,
    database: &str,
    candidate: &DeployContractIdentity<'_>,
    active_contract: Option<&DeployContractIdentity<'_>>,
) {
    use std::fmt::Write as _;

    let _ = write!(human, "\n  database: {database}");
    let _ = write!(
        human,
        "\n  candidate: {} v{} ({})",
        candidate.lineage, candidate.version, candidate.bundle_hash
    );
    if let Some(active) = active_contract {
        let _ = write!(
            human,
            "\n  active: {} v{} ({})",
            active.lineage, active.version, active.bundle_hash
        );
    }
}

#[derive(Serialize)]
struct ApplicationDeployInvalidSyntaxDetails<'a> {
    database: &'a str,
    candidate: &'a DeployContractIdentity<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_contract: Option<&'a DeployContractIdentity<'a>>,
    diagnostic_kind: &'static str,
    diagnostics: SyntaxDiagnostics<'a>,
}

#[derive(Serialize)]
struct ApplicationDeployInvalidSemanticDetails<'a> {
    database: &'a str,
    candidate: &'a DeployContractIdentity<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_contract: Option<&'a DeployContractIdentity<'a>>,
    diagnostic_kind: &'static str,
    diagnostics: SemanticDiagnostics<'a>,
}

#[derive(Serialize)]
struct ApplicationDeployInvalidFallbackDetails<'a> {
    database: &'a str,
    candidate: &'a DeployContractIdentity<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_contract: Option<&'a DeployContractIdentity<'a>>,
    diagnostics: &'static [&'static str],
}

pub(crate) fn render_application_deploy_invalid_source(
    command: CommandIdentity,
    database: &str,
    candidate: &DeployContractIdentity<'_>,
    active_contract: Option<&DeployContractIdentity<'_>>,
    diagnostics: &v1::CompilationDiagnostics,
    source_ctx: Option<(&str, &str)>,
) -> Terminal {
    use v1::compilation_diagnostics::Diagnostics;

    let mut human = format!(
        "{}: locked_contract_invalid: {}",
        command.as_str(),
        domain_failure_message("locked_contract_invalid")
    );
    append_deploy_identity_context(&mut human, database, candidate, active_contract);
    append_compilation_diagnostics_human(&mut human, diagnostics, source_ctx);

    match diagnostics.diagnostics.as_ref() {
        Some(Diagnostics::Syntax(list)) => domain_failure_with_human(
            command,
            "locked_contract_invalid",
            &ApplicationDeployInvalidSyntaxDetails {
                database,
                candidate,
                active_contract,
                diagnostic_kind: "syntax",
                diagnostics: SyntaxDiagnostics(&list.diagnostics),
            },
            human,
        ),
        Some(Diagnostics::Semantic(list)) => domain_failure_with_human(
            command,
            "locked_contract_invalid",
            &ApplicationDeployInvalidSemanticDetails {
                database,
                candidate,
                active_contract,
                diagnostic_kind: "semantic",
                diagnostics: SemanticDiagnostics(&list.diagnostics),
            },
            human,
        ),
        None => domain_failure_with_human(
            command,
            "locked_contract_invalid",
            &ApplicationDeployInvalidFallbackDetails {
                database,
                candidate,
                active_contract,
                diagnostics: &[],
            },
            human,
        ),
    }
}

#[derive(Serialize)]
struct ApplicationDeployContractRejectionDetails<'a> {
    database: &'a str,
    candidate: &'a DeployContractIdentity<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_contract: Option<&'a DeployContractIdentity<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expected_active_version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    actual_active_version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_contract: Option<ContractDescriptorWithCompatibilityDto<'a>>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn render_application_deploy_contract_rejection(
    command: CommandIdentity,
    code: &'static str,
    database: &str,
    candidate: &DeployContractIdentity<'_>,
    active_contract: Option<&DeployContractIdentity<'_>>,
    expected_active_version: Option<u64>,
    actual_active_version: Option<u64>,
    server_contract: Option<&v1::ContractDescriptor>,
) -> Terminal {
    use std::fmt::Write as _;

    let mut human = format!(
        "{}: {code}: {}",
        command.as_str(),
        domain_failure_message(code)
    );
    append_deploy_identity_context(&mut human, database, candidate, active_contract);
    if let Some(expected) = expected_active_version {
        let _ = write!(&mut human, "\n  expected_active_version: {expected}");
    }
    if let Some(actual) = actual_active_version {
        let _ = write!(&mut human, "\n  actual_active_version: {actual}");
    }
    domain_failure_with_human(
        command,
        code,
        &ApplicationDeployContractRejectionDetails {
            database,
            candidate,
            active_contract,
            expected_active_version,
            actual_active_version,
            server_contract: server_contract.map(ContractDescriptorWithCompatibilityDto),
        },
        human,
    )
}

#[derive(Serialize)]
struct ApplicationDeployModuleRejectionDetails<'a> {
    database: &'a str,
    candidate: &'a DeployContractIdentity<'a>,
    module_name: &'a str,
    module_version: u64,
    module_hash: String,
}

pub(crate) fn render_application_deploy_module_rejection(
    command: CommandIdentity,
    code: &'static str,
    database: &str,
    candidate: &DeployContractIdentity<'_>,
    module_name: &str,
    module_version: u64,
    module_hash: String,
) -> Terminal {
    use std::fmt::Write as _;

    let mut human = format!(
        "{}: {code}: {}",
        command.as_str(),
        domain_failure_message(code)
    );
    append_deploy_identity_context(&mut human, database, candidate, None);
    let _ = write!(
        &mut human,
        "\n  module: {module_name} v{module_version} ({module_hash})"
    );
    domain_failure_with_human(
        command,
        code,
        &ApplicationDeployModuleRejectionDetails {
            database,
            candidate,
            module_name,
            module_version,
            module_hash,
        },
        human,
    )
}

pub(crate) fn render_compilation_diagnostics_with_source(
    command: CommandIdentity,
    diagnostics: &v1::CompilationDiagnostics,
    source_ctx: Option<(&str, &str)>,
) -> Terminal {
    use v1::compilation_diagnostics::Diagnostics;
    match diagnostics.diagnostics.as_ref() {
        Some(Diagnostics::Syntax(list)) => domain_failure_with_human(
            command,
            "invalid_syntax",
            &SyntaxResult {
                status: "invalid_syntax",
                diagnostics: SyntaxDiagnostics(&list.diagnostics),
            },
            format_compilation_diagnostics_human(
                command,
                "invalid_syntax",
                diagnostics,
                source_ctx,
            ),
        ),
        Some(Diagnostics::Semantic(list)) => domain_failure_with_human(
            command,
            "invalid_semantic",
            &SemanticResult {
                status: "invalid_semantic",
                diagnostics: SemanticDiagnostics(&list.diagnostics),
            },
            format_compilation_diagnostics_human(
                command,
                "invalid_semantic",
                diagnostics,
                source_ctx,
            ),
        ),
        None => rendering_failure(command),
    }
}

#[cfg(test)]
pub(crate) fn render_contract_deploy(response: &v1::DeployContractResponse) -> Terminal {
    render_contract_deploy_with_identity(CommandIdentity::ContractDeploy, response, None)
}

pub(crate) fn render_contract_deploy_with_source(
    response: &v1::DeployContractResponse,
    source_ctx: Option<(&str, &str)>,
) -> Terminal {
    render_contract_deploy_with_identity(CommandIdentity::ContractDeploy, response, source_ctx)
}

pub(crate) fn render_contract_retire_before(response: &v1::DeployContractResponse) -> Terminal {
    render_contract_deploy_with_identity(CommandIdentity::ContractRetireBefore, response, None)
}

fn render_contract_deploy_with_identity(
    command: CommandIdentity,
    response: &v1::DeployContractResponse,
    source_ctx: Option<(&str, &str)>,
) -> Terminal {
    use v1::deploy_contract_response::Result;
    match response.result.as_ref() {
        Some(Result::Activated(contract)) => {
            let status = if command == CommandIdentity::ContractRetireBefore {
                "retired"
            } else {
                "activated"
            };
            success(
                command,
                status,
                &ContractResult {
                    status,
                    contract: ContractDescriptorDto(contract),
                },
            )
        }
        Some(Result::AlreadyActive(contract)) => success(
            command,
            "already_active",
            &ContractResult {
                status: "already_active",
                contract: ContractDescriptorDto(contract),
            },
        ),
        Some(Result::InvalidSource(diagnostics)) => {
            render_compilation_diagnostics_with_source(command, diagnostics, source_ctx)
        }
        Some(Result::IncompatibleCandidate(contract)) => domain_failure(
            command,
            "incompatible_candidate",
            &IncompatibleContractResult {
                status: "incompatible_candidate",
                contract: ContractDescriptorWithCompatibilityDto(contract),
            },
        ),
        Some(Result::MigrationRequired(contract)) => domain_failure(
            command,
            "migration_required",
            &IncompatibleContractResult {
                status: "migration_required",
                contract: ContractDescriptorWithCompatibilityDto(contract),
            },
        ),
        Some(Result::ExpectedActiveVersionMismatch(mismatch)) => domain_failure(
            command,
            "expected_version_mismatch",
            &ExpectedVersionMismatch {
                status: "expected_version_mismatch",
                actual_active_version: mismatch
                    .actual_active_version
                    .map(|value| value.to_string()),
            },
        ),
        Some(Result::BundleConflict(_)) => domain_failure(
            command,
            "bundle_conflict",
            &StatusResult {
                status: "bundle_conflict",
            },
        ),
        Some(Result::ExpectedApplicationIdentityMismatch(_)) => domain_failure(
            command,
            "expected_application_identity_mismatch",
            &StatusResult {
                status: "expected_application_identity_mismatch",
            },
        ),
        None => rendering_failure(command),
    }
}

pub(crate) fn render_execution(
    command: CommandIdentity,
    response: &v1::ExecuteCommandResponse,
) -> Terminal {
    render_execution_with_field_names(command, response, None)
}

pub(crate) fn render_command_run_execution(
    response: &v1::ExecuteCommandResponse,
    outcome_field_names: Option<&std::collections::BTreeMap<u32, String>>,
) -> Terminal {
    render_execution_with_field_names(CommandIdentity::CommandRun, response, outcome_field_names)
}

fn render_execution_with_field_names(
    command: CommandIdentity,
    response: &v1::ExecuteCommandResponse,
    outcome_field_names: Option<&std::collections::BTreeMap<u32, String>>,
) -> Terminal {
    use v1::execute_command_response::CompletionStatus;
    let status = match CompletionStatus::try_from(response.status) {
        Ok(CompletionStatus::Committed) => "committed",
        Ok(CompletionStatus::Replayed) => "replayed",
        Ok(CompletionStatus::ExecutedReadOnly) => "executed_read_only",
        _ => return rendering_failure(command),
    };
    let outcome = match response.outcome.as_ref() {
        Some(outcome) => outcome,
        None => return rendering_failure(command),
    };
    let named_fields = outcome_field_names.and_then(|names| {
        let Some(v1::value::Kind::RecordValue(record)) = outcome.kind.as_ref() else {
            return None;
        };
        let mut mapped = std::collections::BTreeMap::new();
        for field in &record.fields {
            let field_id = field.field_id?;
            let value = field.value.as_ref()?;
            let name = names.get(&field_id)?.clone();
            mapped.insert(name, OutputValue(value));
        }
        (!mapped.is_empty()).then_some(mapped)
    });
    let committed = status != "executed_read_only";
    success(
        command,
        status,
        &ExecutionDto {
            status,
            commit_sequence: committed.then(|| response.commit_sequence.to_string()),
            contract_version: response.contract_version.to_string(),
            plan_hash: LowerHex(&response.plan_hash),
            outcome_type: &response.outcome_type,
            outcome: OutputValue(outcome),
            outcome_fields: named_fields,
            provenance_uri: (!response.provenance_uri.is_empty())
                .then_some(response.provenance_uri.as_str()),
            durability_mode: (!response.durability_mode.is_empty())
                .then_some(response.durability_mode.as_str()),
            outcome_uri: response.outcome_uri.as_deref(),
        },
    )
}

pub(crate) fn render_outcome(response: &v1::GetOutcomeResponse) -> Terminal {
    use v1::get_outcome_response::Result;
    match response.result.as_ref() {
        Some(Result::NotFound(_)) => success(
            CommandIdentity::CommandOutcome,
            "not_found",
            &StatusResult {
                status: "not_found",
            },
        ),
        Some(Result::Found(execution)) => {
            let nested = ExecutionDto::from_response(execution);
            match nested {
                Some(outcome) => success(
                    CommandIdentity::CommandOutcome,
                    "found",
                    &FoundExecution {
                        status: "found",
                        outcome,
                    },
                ),
                None => rendering_failure(CommandIdentity::CommandOutcome),
            }
        }
        None => rendering_failure(CommandIdentity::CommandOutcome),
    }
}

pub(crate) fn render_entity(response: &v1::GetEntityResponse) -> Terminal {
    use v1::get_entity_response::Result;
    match response.result.as_ref() {
        Some(Result::NotFound(_)) => success(
            CommandIdentity::EntityGet,
            "not_found",
            &StatusResult {
                status: "not_found",
            },
        ),
        Some(Result::Found(entity)) => match entity.fields.as_ref() {
            Some(fields) => success(
                CommandIdentity::EntityGet,
                "found",
                &EntityFound {
                    status: "found",
                    entity_key: PaddedBytes(&entity.entity_key),
                    entity_version: entity.entity_version.to_string(),
                    written_by_contract_version: entity.written_by_contract_version.to_string(),
                    fields: OutputRecord(fields),
                },
            ),
            None => rendering_failure(CommandIdentity::EntityGet),
        },
        None => rendering_failure(CommandIdentity::EntityGet),
    }
}

pub(crate) fn render_commit(response: &v1::GetCommitResponse) -> Terminal {
    use v1::get_commit_response::Result;
    match response.result.as_ref() {
        Some(Result::NotFound(_)) => success(
            CommandIdentity::CommitShow,
            "not_found",
            &StatusResult {
                status: "not_found",
            },
        ),
        Some(Result::Found(commit)) => success(
            CommandIdentity::CommitShow,
            "found",
            &CommitFound {
                status: "found",
                commit: CommitDto(commit),
                history_incarnation: response.history_incarnation.to_string(),
            },
        ),
        None => rendering_failure(CommandIdentity::CommitShow),
    }
}

pub(crate) fn render_projection(response: &v1::QueryProjectionResponse) -> Terminal {
    use v1::query_projection_response::Result;
    match response.result.as_ref() {
        Some(Result::Ready(ready)) => {
            let Some(data) = ready.data.as_ref() else {
                return rendering_failure(CommandIdentity::ProjectionQuery);
            };
            let Some(frontier) = ready.frontier.as_ref() else {
                return rendering_failure(CommandIdentity::ProjectionQuery);
            };
            let Some(observed_fence) = data.observed_fence.as_ref() else {
                return rendering_failure(CommandIdentity::ProjectionQuery);
            };
            success(
                CommandIdentity::ProjectionQuery,
                "ready",
                &ProjectionReady {
                    status: "ready",
                    rows: ProjectionRows(&data.items),
                    next_cursor: data.next_cursor.as_ref().map(|cursor| PaddedBytes(cursor)),
                    observed_fence: ProjectionFence(observed_fence),
                    frontier: Frontier(frontier),
                },
            )
        }
        Some(Result::WaitTimedOut(timeout)) => match timeout.current.as_ref() {
            Some(current) => domain_failure(
                CommandIdentity::ProjectionQuery,
                "wait_timed_out",
                &ProjectionWait {
                    status: "wait_timed_out",
                    required_sequence: timeout.required_sequence.to_string(),
                    current: Frontier(current),
                },
            ),
            None => rendering_failure(CommandIdentity::ProjectionQuery),
        },
        Some(Result::Degraded(degraded)) => {
            let (Some(current), Some(reason)) =
                (degraded.current.as_ref(), degraded.reason.as_ref())
            else {
                return rendering_failure(CommandIdentity::ProjectionQuery);
            };
            domain_failure(
                CommandIdentity::ProjectionQuery,
                "degraded",
                &ProjectionDegraded {
                    status: "degraded",
                    current: Frontier(current),
                    reason: ProjectionReason(reason),
                },
            )
        }
        Some(Result::Invalid(invalid)) => {
            let Some(reason) = projection_failure(invalid.reason) else {
                return rendering_failure(CommandIdentity::ProjectionQuery);
            };
            if invalid.retained_sequence == Some(0) {
                return rendering_failure(CommandIdentity::ProjectionQuery);
            }
            domain_failure(
                CommandIdentity::ProjectionQuery,
                "invalid",
                &ProjectionInvalid {
                    status: "invalid",
                    reason,
                    retained_sequence: invalid.retained_sequence.map(|seq| seq.to_string()),
                },
            )
        }
        None => rendering_failure(CommandIdentity::ProjectionQuery),
    }
}

pub(crate) fn render_bootstrap(
    response: &v1::CreateCapabilityResponse,
    bearer_retained: bool,
) -> Terminal {
    use v1::bootstrap_create_capability_result::Result as BootstrapResult;
    use v1::create_capability_response::Result;
    let Some(Result::Bootstrap(result)) = response.result.as_ref() else {
        return rendering_failure(CommandIdentity::CapabilityBootstrap);
    };
    match result.result.as_ref() {
        Some(BootstrapResult::Created(transition)) => success(
            CommandIdentity::CapabilityBootstrap,
            "created",
            &BootstrapCreated {
                status: "created",
                transition: CapabilityTransitionDto(transition),
                bearer_retained,
            },
        ),
        Some(BootstrapResult::Replayed(transition)) => success(
            CommandIdentity::CapabilityBootstrap,
            "replayed",
            &BootstrapCreated {
                status: "replayed",
                transition: CapabilityTransitionDto(transition),
                bearer_retained,
            },
        ),
        Some(BootstrapResult::BootstrapConflict(_)) => domain_failure(
            CommandIdentity::CapabilityBootstrap,
            "bootstrap_conflict",
            &StatusResult {
                status: "bootstrap_conflict",
            },
        ),
        None => rendering_failure(CommandIdentity::CapabilityBootstrap),
    }
}

pub(crate) enum NormalCreateDisposition {
    Created(v1::CapabilityTransition),
    AlreadyCreated(v1::CapabilityIdentity),
    Conflict,
}

pub(crate) fn take_normal_create_disposition(
    response: &mut v1::CreateCapabilityResponse,
) -> Option<(NormalCreateDisposition, Option<String>)> {
    use v1::create_capability_response::Result;
    use v1::normal_create_capability_result::Result as NormalResult;
    let Result::Normal(mut result) = response.result.take()? else {
        return None;
    };
    match result.result.take()? {
        NormalResult::Created(created) => Some((
            NormalCreateDisposition::Created(created.transition?),
            Some(created.token),
        )),
        NormalResult::AlreadyCreatedTokenUnavailable(identity) => {
            Some((NormalCreateDisposition::AlreadyCreated(identity), None))
        }
        NormalResult::CapabilityIdConflict(_) => Some((NormalCreateDisposition::Conflict, None)),
    }
}

pub(crate) fn render_normal_create(
    command: CommandIdentity,
    disposition: &NormalCreateDisposition,
) -> Terminal {
    match disposition {
        NormalCreateDisposition::Created(transition) => success(
            command,
            "created",
            &NormalCreated {
                status: "created",
                transition: CapabilityTransitionDto(transition),
                credential_retained: true,
            },
        ),
        NormalCreateDisposition::AlreadyCreated(identity) => success(
            command,
            "already_created_token_unavailable",
            &AlreadyCreated {
                status: "already_created_token_unavailable",
                identity: CapabilityIdentityDto(identity),
            },
        ),
        NormalCreateDisposition::Conflict => domain_failure(
            command,
            "capability_id_conflict",
            &StatusResult {
                status: "capability_id_conflict",
            },
        ),
    }
}

pub(crate) fn render_revoke(
    command: CommandIdentity,
    response: &v1::RevokeCapabilityResponse,
) -> Terminal {
    use v1::revoke_capability_response::Result;
    match response.result.as_ref() {
        Some(Result::Revoked(transition)) => success(
            command,
            "revoked",
            &RevokeResult {
                status: "revoked",
                transition: CapabilityTransitionDto(transition),
            },
        ),
        Some(Result::AlreadyRevoked(transition)) => success(
            command,
            "already_revoked",
            &RevokeResult {
                status: "already_revoked",
                transition: CapabilityTransitionDto(transition),
            },
        ),
        Some(Result::CapabilityNotFound(_)) => domain_failure(
            command,
            "capability_not_found",
            &StatusResult {
                status: "capability_not_found",
            },
        ),
        None => rendering_failure(command),
    }
}

#[derive(Serialize)]
struct MaintenanceBusyDto {
    holder: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    holder_operation_id: Option<String>,
    status: &'static str,
}

fn maintenance_holder_kind(value: i32) -> Option<&'static str> {
    match v1::MaintenanceHolderKind::try_from(value).ok()? {
        v1::MaintenanceHolderKind::Unspecified => None,
        v1::MaintenanceHolderKind::OnlineBackup => Some("online_backup"),
        v1::MaintenanceHolderKind::OnlineScrub => Some("online_scrub"),
        v1::MaintenanceHolderKind::OnlineRestore => Some("online_restore"),
        v1::MaintenanceHolderKind::OfflineMaintenance => Some("offline_maintenance"),
        v1::MaintenanceHolderKind::ContractMigration => Some("contract_migration"),
        v1::MaintenanceHolderKind::Promotion => Some("promotion"),
        v1::MaintenanceHolderKind::Demotion => Some("demotion"),
        v1::MaintenanceHolderKind::StartupOrRecovery => Some("startup_or_recovery"),
    }
}

pub(crate) fn render_maintenance_busy(
    command: CommandIdentity,
    busy: &v1::MaintenanceBusy,
) -> Terminal {
    let Some(holder) = maintenance_holder_kind(busy.holder) else {
        return rendering_failure(command);
    };
    let is_startup_or_recovery = busy.holder == v1::MaintenanceHolderKind::StartupOrRecovery as i32;
    let holder_operation_id = if busy.holder_operation_id.is_empty() {
        if !is_startup_or_recovery {
            return rendering_failure(command);
        }
        None
    } else {
        if is_startup_or_recovery {
            return rendering_failure(command);
        }
        let Some(formatted) = format_uuid(&busy.holder_operation_id) else {
            return rendering_failure(command);
        };
        Some(formatted)
    };
    let message = domain_failure_message("maintenance_busy");
    let human = match holder_operation_id.as_deref() {
        Some(operation_id) => format!(
            "{}: maintenance_busy: {message} (holder={holder}, holder_operation_id={operation_id})",
            command.as_str()
        ),
        None => format!(
            "{}: maintenance_busy: {message} (holder={holder})",
            command.as_str()
        ),
    };
    domain_failure_with_human(
        command,
        "maintenance_busy",
        &MaintenanceBusyDto {
            status: "busy",
            holder,
            holder_operation_id,
        },
        human,
    )
}

pub(crate) fn render_create_maintenance_start(
    response: &v1::CreateOfflineBackupResponse,
) -> Terminal {
    render_maintenance_start(
        CommandIdentity::BackupCreate,
        response.disposition,
        response.operation.as_ref(),
        response.busy.as_ref(),
    )
}

pub(crate) fn render_restore_maintenance_start(
    response: &v1::RestoreOfflineBackupResponse,
) -> Terminal {
    render_maintenance_start(
        CommandIdentity::BackupRestore,
        response.disposition,
        response.operation.as_ref(),
        response.busy.as_ref(),
    )
}

pub(crate) fn render_archive_restore_maintenance_start(
    response: &v1::RestoreArchivedBackupResponse,
) -> Terminal {
    render_maintenance_start(
        CommandIdentity::StorageRestore,
        response.disposition,
        response.operation.as_ref(),
        response.busy.as_ref(),
    )
}

pub(crate) fn render_storage_scrub_maintenance_start(
    response: &v1::StartOfflineStorageScrubResponse,
) -> Terminal {
    render_maintenance_start(
        CommandIdentity::StorageScrub,
        response.disposition,
        response.operation.as_ref(),
        response.busy.as_ref(),
    )
}

pub(crate) fn render_retire_maintenance_start(
    response: &v1::RetireOfflineBackupResponse,
) -> Terminal {
    render_maintenance_start(
        CommandIdentity::BackupRetire,
        response.disposition,
        response.operation.as_ref(),
        response.busy.as_ref(),
    )
}

fn render_maintenance_start(
    command: CommandIdentity,
    disposition: i32,
    operation: Option<&v1::OfflineMaintenanceOperation>,
    busy: Option<&v1::MaintenanceBusy>,
) -> Terminal {
    let status = match v1::OfflineMaintenanceStartDisposition::try_from(disposition) {
        Ok(v1::OfflineMaintenanceStartDisposition::Accepted) => "accepted",
        Ok(v1::OfflineMaintenanceStartDisposition::AlreadyAccepted) => "already_accepted",
        Ok(v1::OfflineMaintenanceStartDisposition::Terminal) => "terminal",
        Ok(v1::OfflineMaintenanceStartDisposition::Busy) => {
            if operation.is_some() {
                return rendering_failure(command);
            }
            let Some(busy) = busy else {
                return rendering_failure(command);
            };
            return render_maintenance_busy(command, busy);
        }
        _ => return rendering_failure(command),
    };
    if busy.is_some() {
        return rendering_failure(command);
    }
    let Some(operation) = operation else {
        return rendering_failure(command);
    };
    let Some(operation) = MaintenanceOperationDto::new(status, operation) else {
        return rendering_failure(command);
    };
    operation.terminal(command, status)
}

pub(crate) fn render_maintenance_operation(
    response: &v1::GetOfflineMaintenanceOperationResponse,
) -> Terminal {
    use v1::get_offline_maintenance_operation_response::Result;
    match response.result.as_ref() {
        Some(Result::NotFound(_)) => success(
            CommandIdentity::BackupOperation,
            "not_found",
            &StatusResult {
                status: "not_found",
            },
        ),
        Some(Result::Found(operation)) => {
            let Some(operation) = MaintenanceOperationDto::new("found", operation) else {
                return rendering_failure(CommandIdentity::BackupOperation);
            };
            operation.terminal(CommandIdentity::BackupOperation, "found")
        }
        None => rendering_failure(CommandIdentity::BackupOperation),
    }
}

pub(crate) fn render_contract_migration_start_with_notice(
    command: CommandIdentity,
    disposition: i32,
    operation: Option<&v1::ContractMigrationOperation>,
    busy: Option<&v1::MaintenanceBusy>,
    breaking_client_cutover: bool,
) -> Terminal {
    let status = match v1::ContractMigrationStartDisposition::try_from(disposition) {
        Ok(v1::ContractMigrationStartDisposition::Accepted) => "accepted",
        Ok(v1::ContractMigrationStartDisposition::AlreadyAccepted) => "already_accepted",
        Ok(v1::ContractMigrationStartDisposition::Terminal) => "terminal",
        Ok(v1::ContractMigrationStartDisposition::AlreadyApplied) => "already_applied",
        Ok(v1::ContractMigrationStartDisposition::Busy) => {
            if operation.is_some() {
                return rendering_failure(command);
            }
            let Some(busy) = busy else {
                return rendering_failure(command);
            };
            return render_maintenance_busy(command, busy);
        }
        _ => return rendering_failure(command),
    };
    if busy.is_some() {
        return rendering_failure(command);
    }
    let Some(mut operation) =
        operation.and_then(|operation| MigrationOperationDto::new(status, operation))
    else {
        return rendering_failure(command);
    };
    if breaking_client_cutover {
        operation.client_cutover_notice = Some("[breaking_client_cutover]");
    }
    success(command, status, &operation)
}

/// Renders a migration check that did not succeed inside a command that must
/// go on to apply it (`application deploy --migrate`, `push --migrate`). The
/// check's operation, with its typed failure class, is the error body; the
/// command fails because nothing was applied.
pub(crate) fn render_contract_migration_check_refused(
    disposition: i32,
    operation: Option<&v1::ContractMigrationOperation>,
    busy: Option<&v1::MaintenanceBusy>,
    breaking_client_cutover: bool,
) -> Terminal {
    let command = CommandIdentity::MigrationCheck;
    let status = match v1::ContractMigrationStartDisposition::try_from(disposition) {
        Ok(v1::ContractMigrationStartDisposition::Accepted) => "accepted",
        Ok(v1::ContractMigrationStartDisposition::AlreadyAccepted) => "already_accepted",
        Ok(v1::ContractMigrationStartDisposition::Terminal) => "terminal",
        Ok(v1::ContractMigrationStartDisposition::AlreadyApplied) => "already_applied",
        Ok(v1::ContractMigrationStartDisposition::Busy) => {
            if operation.is_some() {
                return rendering_failure(command);
            }
            let Some(busy) = busy else {
                return rendering_failure(command);
            };
            return render_maintenance_busy(command, busy);
        }
        _ => return rendering_failure(command),
    };
    if busy.is_some() {
        return rendering_failure(command);
    }
    let Some(mut dto) =
        operation.and_then(|operation| MigrationOperationDto::new(status, operation))
    else {
        return rendering_failure(command);
    };
    if breaking_client_cutover {
        dto.client_cutover_notice = Some("[breaking_client_cutover]");
    }
    local_error_with(
        command,
        &dto,
        "migration_check_failed",
        "the contract migration check did not succeed; no migration was applied",
        1,
    )
}

pub(crate) fn render_contract_migration_operation(
    response: &v1::GetContractMigrationOperationResponse,
) -> Terminal {
    render_contract_migration_lookup(CommandIdentity::MigrationOperation, response)
}

pub(crate) fn render_contract_migration_lookup(
    command: CommandIdentity,
    response: &v1::GetContractMigrationOperationResponse,
) -> Terminal {
    use v1::get_contract_migration_operation_response::Result;
    match response.result.as_ref() {
        Some(Result::NotFound(_)) => success(
            command,
            "not_found",
            &StatusResult {
                status: "not_found",
            },
        ),
        Some(Result::Found(operation)) => {
            let Some(operation) = MigrationOperationDto::new("found", operation) else {
                return rendering_failure(command);
            };
            success(command, "found", &operation)
        }
        None => rendering_failure(command),
    }
}

pub(crate) fn render_contract_migration_control(
    command: CommandIdentity,
    action_status: &'static str,
    found: Option<&v1::ContractMigrationOperation>,
    not_found: bool,
) -> Terminal {
    if not_found {
        return local_error(
            command,
            "migration_operation_not_found",
            "no matching online contract migration operation was found on the selected database",
        );
    }
    let Some(operation) = found else {
        return rendering_failure(command);
    };
    let Some(dto) = MigrationOperationDto::new(action_status, operation) else {
        return rendering_failure(command);
    };
    success(command, action_status, &dto)
}

pub(crate) fn render_contract_migration_waited_terminal(
    command: CommandIdentity,
    operation: &v1::ContractMigrationOperation,
    breaking_client_cutover: bool,
) -> Terminal {
    let succeeded = operation.phase == v1::ContractMigrationPhase::Succeeded as i32;
    let status = if succeeded { "succeeded" } else { "failed" };
    let Some(mut dto) = MigrationOperationDto::new(status, operation) else {
        return rendering_failure(command);
    };
    if breaking_client_cutover {
        dto.client_cutover_notice = Some("[breaking_client_cutover]");
    }
    if succeeded {
        success(command, "succeeded", &dto)
    } else if dto.online_phase == Some("aborted") {
        local_error_with(
            command,
            &dto,
            "migration_aborted",
            "online contract migration was aborted before cutover; live predecessor remains active",
            1,
        )
    } else {
        local_error_with(
            command,
            &dto,
            "migration_failed_closed",
            "contract migration failed closed without modifying live data",
            1,
        )
    }
}

pub(crate) fn render_installation_start(
    response: &v1::StartApplicationInstallationResponse,
) -> Terminal {
    let Some(observation) = response.observation.as_ref().and_then(|observation| {
        InstallationObservationDto::new("observed", observation, &response.canonical_receipt)
    }) else {
        return rendering_failure(CommandIdentity::ApplicationInstall);
    };
    let status = observation.phase;
    success(CommandIdentity::ApplicationInstall, status, &observation)
}

pub(crate) fn render_installation_observation(
    response: &v1::GetApplicationInstallationResponse,
) -> Terminal {
    use v1::get_application_installation_response::Result;
    match response.result.as_ref() {
        Some(Result::NotFound(_)) => success(
            CommandIdentity::ApplicationInstallation,
            "not_found",
            &StatusResult {
                status: "not_found",
            },
        ),
        Some(Result::Found(found)) => {
            let Some(observation) = found.observation.as_ref().and_then(|observation| {
                InstallationObservationDto::new("found", observation, &found.canonical_receipt)
            }) else {
                return rendering_failure(CommandIdentity::ApplicationInstallation);
            };
            success(
                CommandIdentity::ApplicationInstallation,
                "found",
                &observation,
            )
        }
        None => rendering_failure(CommandIdentity::ApplicationInstallation),
    }
}

pub(crate) fn render_health(response: &v1::HealthResponse) -> Terminal {
    use v1::health_response::Result;
    match response.result.as_ref() {
        Some(Result::PreBootstrap(health)) => {
            let lifecycle = match v1::PreBootstrapLifecycle::try_from(health.lifecycle) {
                Ok(v1::PreBootstrapLifecycle::Unspecified)
                    if health.liveness
                        && !health.readiness
                        && response.database_alias.is_empty()
                        && response.authentication_audience.is_empty() =>
                {
                    "process_alive"
                }
                Ok(v1::PreBootstrapLifecycle::InitializingValidation) => "initializing_validation",
                Ok(v1::PreBootstrapLifecycle::InitializingBootstrap) => "initializing_bootstrap",
                _ => return rendering_failure(CommandIdentity::ServerHealth),
            };
            success(
                CommandIdentity::ServerHealth,
                "pre_bootstrap",
                &PreBootstrapHealth {
                    status: "pre_bootstrap",
                    database: &response.database_alias,
                    audience: &response.authentication_audience,
                    lifecycle,
                    liveness: health.liveness,
                    readiness: health.readiness,
                },
            )
        }
        Some(Result::Authenticated(health)) => {
            let status = match v1::HealthStatus::try_from(health.status) {
                Ok(v1::HealthStatus::Ready) => "ready",
                Ok(v1::HealthStatus::NotReady) => "not_ready",
                Ok(v1::HealthStatus::Degraded) => "degraded",
                _ => return rendering_failure(CommandIdentity::ServerHealth),
            };
            let (Some(started_at), Some(build)) =
                (health.started_at.as_ref(), health.build.as_ref())
            else {
                return rendering_failure(CommandIdentity::ServerHealth);
            };
            success(
                CommandIdentity::ServerHealth,
                status,
                &AuthenticatedHealth {
                    status,
                    database: &response.database_alias,
                    audience: &response.authentication_audience,
                    active_contract_version: health
                        .active_contract_version
                        .map(|value| value.to_string()),
                    last_commit_sequence: health
                        .last_commit_sequence
                        .map(|value| value.to_string()),
                    history_incarnation: health.history_incarnation.to_string(),
                    database_id: health
                        .database_lineage
                        .as_ref()
                        .map(|lineage| UuidText(&lineage.database_id)),
                    leadership_epoch: health
                        .database_lineage
                        .as_ref()
                        .map(|lineage| lineage.leadership_epoch.to_string()),
                    components: HealthComponents(&health.components),
                    storage_scrub: health.storage_scrub.as_ref().map(StorageScrubDto),
                    projection_source_findings: (!health.projection_source_findings.is_empty())
                        .then_some(ProjectionSourceFindingsDto(
                            &health.projection_source_findings,
                        )),
                    started_at: TimestampDto(started_at),
                    build: BuildDto(build),
                },
            )
        }
        None => rendering_failure(CommandIdentity::ServerHealth),
    }
}

pub(crate) fn render_follower_status(response: &v1::HealthResponse) -> Terminal {
    use v1::health_response::Result;
    let Some(Result::Authenticated(health)) = response.result.as_ref() else {
        return rendering_failure(CommandIdentity::FollowerStatus);
    };
    let Some(component) = health.components.iter().find(|component| {
        v1::HealthComponentKind::try_from(component.component)
            == Ok(v1::HealthComponentKind::Replication)
    }) else {
        return rendering_failure(CommandIdentity::FollowerStatus);
    };
    let status = match v1::HealthComponentStatus::try_from(component.status) {
        Ok(v1::HealthComponentStatus::Healthy) => "healthy",
        Ok(v1::HealthComponentStatus::Degraded) => "degraded",
        Ok(v1::HealthComponentStatus::Unavailable) => "unavailable",
        _ => return rendering_failure(CommandIdentity::FollowerStatus),
    };
    let Some(replication) = component.replication.as_ref() else {
        return rendering_failure(CommandIdentity::FollowerStatus);
    };
    let role = match v1::ReplicationRole::try_from(replication.role) {
        Ok(v1::ReplicationRole::Primary) => "primary",
        Ok(v1::ReplicationRole::Follower) => "follower",
        _ => return rendering_failure(CommandIdentity::FollowerStatus),
    };
    let Some(applied_frontier) = replication.applied_frontier.as_ref() else {
        return rendering_failure(CommandIdentity::FollowerStatus);
    };
    #[derive(Serialize)]
    struct FollowerStatusSummary<'a> {
        status: &'a str,
        database: &'a str,
        history_incarnation: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        database_id: Option<UuidText<'a>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        leadership_epoch: Option<String>,
        role: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        source_frontier: Option<ReplicationFrontierDto<'a>>,
        applied_frontier: ReplicationFrontierDto<'a>,
        #[serde(skip_serializing_if = "Option::is_none")]
        acknowledged_frontier: Option<ReplicationFrontierDto<'a>>,
        #[serde(skip_serializing_if = "Option::is_none")]
        registered_followers: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        application_lag_sequences: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        administration_lag_sequences: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        journal_application_lag_sequences: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        journal_administration_lag_sequences: Option<String>,
    }
    success(
        CommandIdentity::FollowerStatus,
        status,
        &FollowerStatusSummary {
            status,
            database: &response.database_alias,
            history_incarnation: health.history_incarnation.to_string(),
            database_id: health
                .database_lineage
                .as_ref()
                .map(|lineage| UuidText(&lineage.database_id)),
            leadership_epoch: health
                .database_lineage
                .as_ref()
                .map(|lineage| lineage.leadership_epoch.to_string()),
            role,
            source_frontier: replication
                .source_frontier
                .as_ref()
                .map(ReplicationFrontierDto),
            applied_frontier: ReplicationFrontierDto(applied_frontier),
            acknowledged_frontier: replication
                .acknowledged_frontier
                .as_ref()
                .map(ReplicationFrontierDto),
            registered_followers: replication.registered_followers,
            application_lag_sequences: replication
                .application_lag_sequences
                .map(|value| value.to_string()),
            administration_lag_sequences: replication
                .administration_lag_sequences
                .map(|value| value.to_string()),
            journal_application_lag_sequences: replication
                .journal_application_lag_sequences
                .map(|value| value.to_string()),
            journal_administration_lag_sequences: replication
                .journal_administration_lag_sequences
                .map(|value| value.to_string()),
        },
    )
}

pub(crate) fn rendering_failure(command: CommandIdentity) -> Terminal {
    Terminal {
        command,
        json: Err(RenderFailure::Failed),
        diagnostics: Vec::new(),
        diagnostic_source_applied: false,
        authoring_v2: None,
        human: Err(RenderFailure::Failed),
        failed: true,
        exit: 2,
    }
}

fn public_error(command: CommandIdentity, error: &PublicError) -> Terminal {
    let exit = if error.code() == "outcome_unknown" {
        3
    } else {
        1
    };
    let mut terminal = error_with_exit(
        command,
        &PublicErrorDto(error),
        error.code(),
        error.safe_message(),
        exit,
    );
    if let PublicErrorDetails::ContractMismatch {
        active_contract_version: None,
    } = error.details()
    {
        // ADR-0062 Amendment 2: no version to refresh to; deploy one.
        terminal.human = Ok(format!(
            "{}: {}: no active contract; deploy one",
            command.as_str(),
            error.code(),
        ));
    }
    if let PublicErrorDetails::Validation(issues) = error.details() {
        // ADR-0050 backup-name amendment decision 3: name each value-free
        // cause, so a refusal tells the operator which check failed.
        let mut codes: Vec<&'static str> = Vec::new();
        for issue in issues.as_slice() {
            let code = issue.code().code();
            if !codes.contains(&code) {
                codes.push(code);
            }
        }
        terminal.human = Ok(format!(
            "{}: {}: {}",
            command.as_str(),
            error.code(),
            codes.join(", ")
        ));
    }
    if let Some(remedy) = error.operator_remedy() {
        // ADR-0405 decision 9: name the supported command to run instead.
        terminal.human = Ok(format!(
            "{}: {}: {}; fix: {}",
            command.as_str(),
            error.code(),
            error.safe_message(),
            remedy.fix()
        ));
    }
    terminal
}

fn application_error(command: CommandIdentity, error: &ApplicationError) -> Terminal {
    let exit = if matches!(
        error.code(),
        riffdb_client_rust::ApplicationErrorCode::OutcomeUnknown
    ) {
        3
    } else {
        1
    };
    error_with_exit(
        command,
        &ApplicationErrorDto(error),
        error.code().as_str(),
        error.safe_message(),
        exit,
    )
}

fn error_with_exit<T: Serialize>(
    command: CommandIdentity,
    error: &T,
    code: &str,
    message: &str,
    exit: u8,
) -> Terminal {
    Terminal::new(
        command,
        false,
        error,
        format!("{}: {code}: {message}", command.as_str()),
        true,
        exit,
    )
}

impl Terminal {
    pub(crate) fn with_readiness_diagnostics(
        mut self,
        diagnostics: Vec<crate::readiness_diagnostics::ReadinessDiagnostic>,
    ) -> Self {
        if self.diagnostics.len().saturating_add(diagnostics.len()) > 32 {
            self.json = Err(RenderFailure::TooLarge);
            self.human = Err(RenderFailure::TooLarge);
            return self;
        }
        self.diagnostics
            .extend(diagnostics.into_iter().map(OperatorDiagnostic::Readiness));
        self
    }

    pub(crate) fn with_credential_file_cause(
        mut self,
        cause: riffdb_client_rust::BearerCredentialFileCause,
    ) -> Self {
        self.diagnostics.push(OperatorDiagnostic::CredentialFile(
            crate::config_diagnostics::CredentialFileDiagnostic {
                source: crate::config_diagnostics::ConfigSource::Default,
                cause,
            },
        ));
        self
    }

    pub(crate) fn with_configuration_sources(
        mut self,
        sources: [crate::config_diagnostics::ConfigSource; 10],
    ) -> Self {
        if !self.diagnostic_source_applied {
            for diagnostic in &mut self.diagnostics {
                match diagnostic {
                    OperatorDiagnostic::Configuration(diagnostic) => {
                        diagnostic.source = sources[diagnostic.setting.index()]
                    }
                    OperatorDiagnostic::CredentialFile(diagnostic) => {
                        diagnostic.source = sources
                            [crate::config_diagnostics::ConfigSetting::CredentialFile.index()]
                    }
                    OperatorDiagnostic::Transport { .. }
                    | OperatorDiagnostic::Readiness(_)
                    | OperatorDiagnostic::Local(_) => {}
                }
            }
            self.diagnostic_source_applied = true;
        }
        self
    }
    fn with_tls_failure(mut self, failure: riffdb_client_rust::TlsClientFailure) -> Self {
        let diagnostic = OperatorDiagnostic::from_tls(failure);
        self.diagnostics.push(diagnostic);
        self
    }

    /// Appends one closed, path-free local cause: shown after the human line and
    /// in `json-v2` diagnostics, never in the closed v1 envelope.
    pub(crate) fn with_local_diagnostic(
        mut self,
        diagnostic: crate::local_diagnostics::LocalDiagnostic,
    ) -> Self {
        if self.diagnostics.len() >= 32 {
            self.json = Err(RenderFailure::TooLarge);
            self.human = Err(RenderFailure::TooLarge);
            return self;
        }
        self.diagnostics.push(OperatorDiagnostic::Local(diagnostic));
        self
    }

    pub(crate) fn with_configuration_diagnostic(
        mut self,
        diagnostic: ConfigurationDiagnostic,
    ) -> Self {
        if self.diagnostics.len() >= 32 {
            self.json = Err(RenderFailure::TooLarge);
            self.human = Err(RenderFailure::TooLarge);
            return self;
        }
        self.diagnostics
            .push(OperatorDiagnostic::Configuration(diagnostic));
        self
    }

    fn new<T: Serialize>(
        command: CommandIdentity,
        ok: bool,
        payload: &T,
        human: String,
        failed: bool,
        exit: u8,
    ) -> Self {
        let mut buffer = BoundedBuffer::new(MAX_OUTPUT_BYTES - 1);
        let json = match serde_json::to_writer(
            &mut buffer,
            &Envelope {
                command,
                ok,
                payload,
            },
        ) {
            Ok(()) => {
                let mut bytes = buffer.into_bytes();
                bytes.push(b'\n');
                Ok(bytes)
            }
            Err(_) if buffer.overflowed() => Err(RenderFailure::TooLarge),
            Err(_) => Err(RenderFailure::Failed),
        };
        let human = if human.len().saturating_add(1) > MAX_OUTPUT_BYTES {
            Err(RenderFailure::TooLarge)
        } else {
            Ok(human)
        };
        Self {
            command,
            json,
            diagnostics: Vec::new(),
            diagnostic_source_applied: false,
            authoring_v2: None,
            human,
            failed,
            exit,
        }
    }

    pub(crate) fn emit(
        self,
        mode: OutputMode,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> ExitCode {
        let command = self.command;
        match mode {
            OutputMode::Json | OutputMode::JsonV2 => match if mode == OutputMode::JsonV2 {
                self.authoring_v2.unwrap_or_else(|| {
                    self.json
                        .and_then(|bytes| render_terminal_v2(&bytes, &self.diagnostics))
                })
            } else {
                self.json
            } {
                Ok(bytes) => {
                    let written = stdout.write_all(&bytes).and_then(|()| stdout.flush());
                    if written
                        .as_ref()
                        .err()
                        .is_none_or(|error| error.kind() == io::ErrorKind::BrokenPipe)
                    {
                        ExitCode::from(self.exit)
                    } else {
                        write_emergency(stderr, command, RenderFailure::Failed);
                        ExitCode::from(2)
                    }
                }
                Err(RenderFailure::TooLarge) => {
                    write_emergency(stderr, command, RenderFailure::TooLarge);
                    ExitCode::from(2)
                }
                Err(RenderFailure::Failed) => {
                    write_emergency(stderr, command, RenderFailure::Failed);
                    ExitCode::from(2)
                }
            },
            OutputMode::Human => match self.human {
                Ok(mut human) => {
                    for diagnostic in &self.diagnostics {
                        human.push_str("\n  ");
                        human.push_str(&diagnostic.human());
                    }
                    if human.len().saturating_add(1) > MAX_OUTPUT_BYTES {
                        write_emergency(stderr, command, RenderFailure::TooLarge);
                        return ExitCode::from(2);
                    }
                    let rendered = if self.failed {
                        writeln!(stderr, "{human}").and_then(|()| stderr.flush())
                    } else {
                        writeln!(stdout, "{human}").and_then(|()| stdout.flush())
                    };
                    if rendered.is_ok()
                        || (!self.failed
                            && rendered
                                .as_ref()
                                .err()
                                .is_some_and(|error| error.kind() == io::ErrorKind::BrokenPipe))
                    {
                        ExitCode::from(self.exit)
                    } else {
                        write_emergency(&mut io::stderr(), command, RenderFailure::Failed);
                        ExitCode::from(2)
                    }
                }
                Err(RenderFailure::TooLarge) => {
                    write_emergency(stderr, command, RenderFailure::TooLarge);
                    ExitCode::from(2)
                }
                Err(RenderFailure::Failed) => {
                    write_emergency(stderr, command, RenderFailure::Failed);
                    ExitCode::from(2)
                }
            },
        }
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn json_bytes(&self) -> Option<&[u8]> {
        self.json.as_deref().ok()
    }

    /// The process exit status this terminal ends the command with.
    #[cfg(feature = "test-fixtures")]
    pub(crate) fn exit_status(&self) -> u8 {
        self.exit
    }
}

fn render_terminal_v2(
    bytes: &[u8],
    diagnostics: &[OperatorDiagnostic],
) -> Result<Vec<u8>, RenderFailure> {
    if diagnostics.len() > 32 {
        return Err(RenderFailure::TooLarge);
    }
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| RenderFailure::Failed)?;
    // Authoring diagnostics have their own versioned shape; their v2 renderer is selected at construction.
    if value.get("version").is_some() {
        return Ok(bytes.to_vec());
    }
    let diagnostic_bytes = serde_json::to_vec(diagnostics).map_err(|_| RenderFailure::Failed)?;
    if diagnostic_bytes.len() > 65536 {
        return Err(RenderFailure::TooLarge);
    }
    struct V2<'a> {
        value: &'a serde_json::Value,
        diagnostics: &'a [OperatorDiagnostic],
    }
    impl Serialize for V2<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut map = serializer.serialize_map(Some(5))?;
            map.serialize_entry("schema", "riffdb.cli.output/v2")?;
            map.serialize_entry("command", &self.value["command"])?;
            map.serialize_entry("ok", &self.value["ok"])?;
            let key = if self.value["ok"] == true {
                "result"
            } else {
                "error"
            };
            map.serialize_entry(key, &self.value[key])?;
            map.serialize_entry("diagnostics", self.diagnostics)?;
            map.end()
        }
    }
    let mut buffer = BoundedBuffer::new(MAX_OUTPUT_BYTES - 1);
    serde_json::to_writer(
        &mut buffer,
        &V2 {
            value: &value,
            diagnostics,
        },
    )
    .map_err(|_| {
        if buffer.overflowed() {
            RenderFailure::TooLarge
        } else {
            RenderFailure::Failed
        }
    })?;
    let mut bytes = buffer.into_bytes();
    bytes.push(b'\n');
    Ok(bytes)
}

fn write_emergency(stderr: &mut dyn Write, command: CommandIdentity, failure: RenderFailure) {
    let (code, message) = match failure {
        RenderFailure::TooLarge => ("output_too_large", "output exceeds the CLI limit"),
        RenderFailure::Failed => ("output_render_failed", "output rendering failed"),
    };
    let _ = writeln!(stderr, "{}: {code}: {message}", command.as_str());
}

struct BoundedBuffer {
    bytes: Vec<u8>,
    limit: usize,
    overflowed: bool,
}

impl BoundedBuffer {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(limit.min(8 * 1024)),
            limit,
            overflowed: false,
        }
    }

    const fn overflowed(&self) -> bool {
        self.overflowed
    }

    fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl Write for BoundedBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self
            .bytes
            .len()
            .checked_add(bytes.len())
            .is_none_or(|length| length > self.limit)
        {
            self.overflowed = true;
            return Err(io::Error::other("bounded output exceeded"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
enum HumanValue {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Self>),
    Object(Vec<(String, Self)>),
}

impl<'de> Deserialize<'de> for HumanValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(HumanValueVisitor)
    }
}

struct HumanValueVisitor;

impl<'de> Visitor<'de> for HumanValueVisitor {
    type Value = HumanValue;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a closed CLI JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, value: bool) -> Result<Self::Value, E> {
        Ok(HumanValue::Bool(value))
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
        Ok(HumanValue::Number(value.to_string()))
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
        Ok(HumanValue::Number(value.to_string()))
    }

    fn visit_f64<E: serde::de::Error>(self, _value: f64) -> Result<Self::Value, E> {
        Err(E::custom("floating-point CLI output is forbidden"))
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
        Ok(HumanValue::String(value.to_owned()))
    }

    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(HumanValue::String(value))
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(HumanValue::Null)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(HumanValue::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<Self::Value, A::Error> {
        let mut values = Vec::with_capacity(sequence.size_hint().unwrap_or(0).min(1_024));
        while let Some(value) = sequence.next_element()? {
            values.push(value);
        }
        Ok(HumanValue::Array(values))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut values = Vec::with_capacity(map.size_hint().unwrap_or(0).min(1_024));
        while let Some((key, value)) = map.next_entry()? {
            values.push((key, value));
        }
        Ok(HumanValue::Object(values))
    }
}

struct BoundedText {
    value: String,
}

impl BoundedText {
    fn new() -> Self {
        Self {
            value: String::with_capacity(256),
        }
    }

    fn push(&mut self, value: &str) -> Result<(), RenderFailure> {
        if self
            .value
            .len()
            .checked_add(value.len())
            .is_none_or(|length| length + 1 > MAX_OUTPUT_BYTES)
        {
            return Err(RenderFailure::TooLarge);
        }
        self.value.push_str(value);
        Ok(())
    }
}

fn render_human_success(
    command: CommandIdentity,
    status: &str,
    json: &[u8],
) -> Result<String, RenderFailure> {
    let envelope = serde_json::from_slice::<HumanValue>(json).map_err(|_| RenderFailure::Failed)?;
    let HumanValue::Object(fields) = envelope else {
        return Err(RenderFailure::Failed);
    };
    let result = fields
        .iter()
        .find_map(|(key, value)| (key == "result").then_some(value))
        .ok_or(RenderFailure::Failed)?;
    let HumanValue::Object(fields) = result else {
        return Err(RenderFailure::Failed);
    };

    let mut output = BoundedText::new();
    output.push(command.as_str())?;
    output.push(": ")?;
    output.push(status)?;
    for (key, value) in fields {
        if key != "status" {
            render_human_field(&mut output, 1, key, value)?;
        }
    }
    Ok(output.value)
}

fn render_human_field(
    output: &mut BoundedText,
    depth: usize,
    key: &str,
    value: &HumanValue,
) -> Result<(), RenderFailure> {
    output.push("\n")?;
    push_indent(output, depth)?;
    output.push(key)?;
    output.push(":")?;
    match value {
        HumanValue::Array(values) => {
            output.push(" ")?;
            if values.is_empty() {
                output.push("[]")?;
                return Ok(());
            }
            output.push(&values.len().to_string())?;
            for (index, value) in values.iter().enumerate() {
                output.push("\n")?;
                push_indent(output, depth + 1)?;
                output.push("[")?;
                output.push(&index.to_string())?;
                output.push("]:")?;
                render_human_nested(output, depth + 2, value)?;
            }
        }
        HumanValue::Object(fields) => {
            for (key, value) in fields {
                render_human_field(output, depth + 1, key, value)?;
            }
        }
        _ => {
            output.push(" ")?;
            render_human_scalar(output, value)?;
        }
    }
    Ok(())
}

fn render_human_nested(
    output: &mut BoundedText,
    depth: usize,
    value: &HumanValue,
) -> Result<(), RenderFailure> {
    match value {
        HumanValue::Object(fields) => {
            for (key, value) in fields {
                render_human_field(output, depth, key, value)?;
            }
        }
        HumanValue::Array(values) => {
            output.push(" ")?;
            if values.is_empty() {
                output.push("[]")?;
            } else {
                output.push(&values.len().to_string())?;
            }
        }
        _ => {
            output.push(" ")?;
            render_human_scalar(output, value)?;
        }
    }
    Ok(())
}

fn render_human_scalar(output: &mut BoundedText, value: &HumanValue) -> Result<(), RenderFailure> {
    match value {
        HumanValue::Null => output.push("null"),
        HumanValue::Bool(value) => output.push(if *value { "true" } else { "false" }),
        HumanValue::Number(value) => output.push(value),
        HumanValue::String(value) => {
            for character in value.chars() {
                if character.is_control() || character == '\\' {
                    for escaped in character.escape_default() {
                        let mut bytes = [0_u8; 4];
                        output.push(escaped.encode_utf8(&mut bytes))?;
                    }
                } else {
                    let mut bytes = [0_u8; 4];
                    output.push(character.encode_utf8(&mut bytes))?;
                }
            }
            Ok(())
        }
        HumanValue::Array(_) | HumanValue::Object(_) => Err(RenderFailure::Failed),
    }
}

fn push_indent(output: &mut BoundedText, depth: usize) -> Result<(), RenderFailure> {
    for _ in 0..depth {
        output.push("  ")?;
    }
    Ok(())
}

struct Envelope<'a, T> {
    command: CommandIdentity,
    ok: bool,
    payload: &'a T,
}

impl<T: Serialize> Serialize for Envelope<'_, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(4))?;
        map.serialize_entry("schema", OUTPUT_SCHEMA)?;
        map.serialize_entry("command", self.command.as_str())?;
        map.serialize_entry("ok", &self.ok)?;
        map.serialize_entry(if self.ok { "result" } else { "error" }, self.payload)?;
        map.end()
    }
}

struct LocalError {
    code: &'static str,
    message: &'static str,
}

impl LocalError {
    const fn new(code: &'static str, message: &'static str) -> Self {
        Self { code, message }
    }
}

impl<'a> From<(&'a &'static str, &'a &'static str)> for LocalError {
    fn from((code, message): (&'a &'static str, &'a &'static str)) -> Self {
        Self::new(code, message)
    }
}

struct ClientErrorDto {
    code: &'static str,
    message: &'static str,
}

impl ClientErrorDto {
    const fn kind() -> &'static str {
        "client"
    }
}

impl Serialize for LocalError {
    // Replaced below by the hand-written implementation to freeze key order.
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("type", "local")?;
        map.serialize_entry("code", self.code)?;
        map.serialize_entry("message", self.message)?;
        map.end()
    }
}

impl Serialize for ClientErrorDto {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("type", Self::kind())?;
        map.serialize_entry("code", self.code)?;
        map.serialize_entry("message", self.message)?;
        map.end()
    }
}

struct UncertainError<'a> {
    code: &'static str,
    message: &'static str,
    recovery_action: &'static str,
    capability_id: Option<&'a str>,
}

struct MaintenanceUncertainError<'a> {
    code: &'static str,
    message: &'static str,
    recovery_action: &'static str,
    operation_id: &'a str,
}

#[derive(Serialize)]
struct InstallationUncertainError<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    code: &'static str,
    message: &'static str,
    recovery_action: &'static str,
    campaign_id: &'a str,
}

#[derive(Serialize)]
struct FollowerFailoverUncertainError<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    code: &'static str,
    message: &'static str,
    recovery_action: &'static str,
    stage: &'a str,
    fence_operation_id: &'a str,
    operation_id: &'a str,
}

impl Serialize for MaintenanceUncertainError<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("type", "uncertain")?;
        map.serialize_entry("code", self.code)?;
        map.serialize_entry("message", self.message)?;
        map.serialize_entry("recovery_action", self.recovery_action)?;
        map.serialize_entry("maintenance_operation_id", self.operation_id)?;
        map.end()
    }
}

impl Serialize for UncertainError<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("type", "uncertain")?;
        map.serialize_entry("code", self.code)?;
        map.serialize_entry("message", self.message)?;
        map.serialize_entry("recovery_action", self.recovery_action)?;
        if let Some(capability_id) = self.capability_id {
            map.serialize_entry("capability_id", capability_id)?;
        }
        map.end()
    }
}

struct PublicErrorDto<'a>(&'a PublicError);

impl Serialize for PublicErrorDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let error = self.0;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("type", "public")?;
        map.serialize_entry("code", error.code())?;
        map.serialize_entry("message", error.safe_message())?;
        map.serialize_entry("recovery_action", recovery_action(error.recovery_action()))?;
        match error.details() {
            PublicErrorDetails::None => {}
            PublicErrorDetails::Validation(issues) => {
                map.serialize_entry("details", &ValidationDetails(issues.as_slice()))?;
            }
            PublicErrorDetails::ContractMismatch {
                active_contract_version,
            } => {
                map.serialize_entry(
                    "details",
                    &ContractMismatchDetails(
                        active_contract_version.map(riffdb_types::ContractVersion::get),
                    ),
                )?;
            }
            PublicErrorDetails::CommandExecutionFailed { code } => {
                let code = match code.code() {
                    1 => "arithmetic_fault",
                    2 => "resource_limit",
                    _ => return Err(S::Error::custom("unknown execution failure")),
                };
                map.serialize_entry("details", &ExecutionFailureDetails(code))?;
            }
            PublicErrorDetails::ResourceLimit(resource) => {
                map.serialize_entry(
                    "details",
                    &std::collections::BTreeMap::from([
                        ("code", "resource_limit"),
                        ("resource", resource.as_str()),
                    ]),
                )?;
            }
        }
        if let Some(diagnostic) = error.authorization_diagnostic() {
            map.serialize_entry("authorization_diagnostic", diagnostic.as_str())?;
        }
        if let Some(diagnostic) = error.idempotency_diagnostic() {
            map.serialize_entry("idempotency_diagnostic", diagnostic.as_str())?;
        }
        if let Some(remedy) = error.operator_remedy() {
            // ADR-0405 decision 9: the closed remedy and the command to run.
            map.serialize_entry("remedy", remedy.as_str())?;
            map.serialize_entry("fix", remedy.fix())?;
        }
        if let Some(incident_id) = error.incident_id() {
            map.serialize_entry("incident_id", &incident_id.to_string())?;
        }
        map.end()
    }
}

struct ApplicationErrorDto<'a>(&'a ApplicationError);

impl Serialize for ApplicationErrorDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let error = self.0;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("type", "application")?;
        map.serialize_entry("code", error.code().as_str())?;
        map.serialize_entry("message", error.safe_message())?;
        if let Some(resource) = error.execution_resource() {
            map.serialize_entry("resource", resource.as_str())?;
        }
        map.serialize_entry("category", error.category().as_str())?;
        map.serialize_entry("recovery_action", error.recovery_action().as_str())?;
        map.serialize_entry("operation", error.operation().as_str())?;
        if let Some((lineage, version)) = error.context().contract() {
            map.serialize_entry("contract_lineage", lineage.as_str())?;
            map.serialize_entry("contract_version", &version.to_string())?;
        }
        if let Some(symbol) = error.context().operation_symbol() {
            map.serialize_entry("operation_symbol", symbol)?;
        }
        if !error.context().symbol_path().is_empty() {
            map.serialize_entry("symbol_path", error.context().symbol_path())?;
        }
        if let Some(diagnostic) = error.context().authorization_diagnostic() {
            map.serialize_entry("authorization_diagnostic", diagnostic.as_str())?;
        }
        if let Some(diagnostic) = error.context().idempotency_diagnostic() {
            map.serialize_entry("idempotency_diagnostic", diagnostic.as_str())?;
        }
        if let Some(span) = error.context().source_span() {
            map.serialize_entry(
                "source_span",
                &ApplicationSourceSpanDto {
                    start: span.start().to_string(),
                    end: span.end().to_string(),
                },
            )?;
        }
        let fixes = error
            .fixes()
            .iter()
            .map(|fix| fix.as_str())
            .collect::<Vec<_>>();
        map.serialize_entry("fixes", &fixes)?;
        if let Some(trace_id) = error.context().trace_id() {
            map.serialize_entry("trace_id", &trace_id.to_string())?;
        }
        if let Some(incident_id) = error.incident_id() {
            map.serialize_entry("incident_id", &incident_id.to_string())?;
        }
        map.end()
    }
}

#[derive(Serialize)]
struct ApplicationSourceSpanDto {
    start: String,
    end: String,
}

fn recovery_action(action: RecoveryAction) -> &'static str {
    match action {
        RecoveryAction::CorrectRequest => "correct_request",
        RecoveryAction::Retry => "retry",
        RecoveryAction::ResolveWithSameIdempotencyKey => "resolve_with_same_idempotency_key",
        RecoveryAction::ObtainPermission => "obtain_permission",
        RecoveryAction::RefreshContract => "refresh_contract",
        RecoveryAction::ContactOperator => "contact_operator",
    }
}

#[derive(Serialize)]
struct StatusResult<'a> {
    status: &'a str,
}

#[derive(Serialize)]
struct SyntaxResult<'a> {
    status: &'a str,
    diagnostics: SyntaxDiagnostics<'a>,
}

struct SyntaxDiagnostics<'a>(&'a [v1::SyntaxDiagnostic]);

impl Serialize for SyntaxDiagnostics<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for diagnostic in self.0 {
            sequence.serialize_element(&SyntaxDiagnosticDto(diagnostic))?;
        }
        sequence.end()
    }
}

struct SyntaxDiagnosticDto<'a>(&'a v1::SyntaxDiagnostic);

impl Serialize for SyntaxDiagnosticDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let diagnostic = self.0;
        let span = diagnostic
            .span
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing syntax span"))?;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("code", &diagnostic.code)?;
        map.serialize_entry("summary", &diagnostic.summary)?;
        if let Some(help) = diagnostic.help.as_deref() {
            map.serialize_entry("help", help)?;
        }
        map.serialize_entry("span", &SpanDto(span))?;
        map.serialize_entry("expected", &diagnostic.expected)?;
        map.end()
    }
}

#[derive(Serialize)]
struct SemanticResult<'a> {
    status: &'a str,
    diagnostics: SemanticDiagnostics<'a>,
}

struct SemanticDiagnostics<'a>(&'a [v1::SemanticDiagnostic]);

impl Serialize for SemanticDiagnostics<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for diagnostic in self.0 {
            sequence.serialize_element(&SemanticDiagnosticDto(diagnostic))?;
        }
        sequence.end()
    }
}

struct SemanticDiagnosticDto<'a>(&'a v1::SemanticDiagnostic);

impl Serialize for SemanticDiagnosticDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let diagnostic = self.0;
        let primary_span = diagnostic
            .primary_span
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing semantic span"))?;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("code", &diagnostic.code)?;
        map.serialize_entry("summary", &diagnostic.summary)?;
        if let Some(help) = diagnostic.help.as_deref() {
            map.serialize_entry("help", help)?;
        }
        map.serialize_entry("primary_span", &SpanDto(primary_span))?;
        if let Some(span) = diagnostic.related_span.as_ref() {
            map.serialize_entry("related_span", &SpanDto(span))?;
        }
        map.end()
    }
}

struct SpanDto<'a>(&'a v1::SourceSpan);

impl Serialize for SpanDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("start", &self.0.start)?;
        map.serialize_entry("end", &self.0.end)?;
        map.end()
    }
}

struct ContractDescriptorDto<'a>(&'a v1::ContractDescriptor);

impl Serialize for ContractDescriptorDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let descriptor = self.0;
        let len = 5 + usize::from(descriptor.serving_floor_version.is_some());
        let mut map = serializer.serialize_map(Some(len))?;
        map.serialize_entry("contract_lineage", &descriptor.contract_lineage)?;
        map.serialize_entry("contract_version", &descriptor.contract_version.to_string())?;
        map.serialize_entry("bundle_hash", &LowerHex(&descriptor.bundle_hash))?;
        map.serialize_entry("source_hash", &LowerHex(&descriptor.source_hash))?;
        map.serialize_entry("plan_root_hash", &LowerHex(&descriptor.plan_root_hash))?;
        if let Some(floor) = descriptor.serving_floor_version {
            map.serialize_entry("serving_floor_version", &floor.to_string())?;
        }
        map.end()
    }
}

#[derive(Serialize)]
struct ContractResult<'a> {
    status: &'a str,
    contract: ContractDescriptorDto<'a>,
}

#[derive(Serialize)]
struct IncompatibleContractResult<'a> {
    status: &'a str,
    contract: ContractDescriptorWithCompatibilityDto<'a>,
}

struct ContractDescriptorWithCompatibilityDto<'a>(&'a v1::ContractDescriptor);

impl Serialize for ContractDescriptorWithCompatibilityDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let descriptor = self.0;
        let compatibility = descriptor
            .compatibility
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing compatibility summary"))?;
        let mut map = serializer.serialize_map(Some(6))?;
        map.serialize_entry("contract_lineage", &descriptor.contract_lineage)?;
        map.serialize_entry("contract_version", &descriptor.contract_version.to_string())?;
        map.serialize_entry("bundle_hash", &LowerHex(&descriptor.bundle_hash))?;
        map.serialize_entry("source_hash", &LowerHex(&descriptor.source_hash))?;
        map.serialize_entry("plan_root_hash", &LowerHex(&descriptor.plan_root_hash))?;
        map.serialize_entry("compatibility", &CompatibilitySummaryDto(compatibility))?;
        map.end()
    }
}

struct CompatibilitySummaryDto<'a>(&'a v1::ContractCompatibilitySummary);

impl Serialize for CompatibilitySummaryDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let summary = self.0;
        let overall = match v1::ContractCompatibilityClass::try_from(summary.overall) {
            Ok(v1::ContractCompatibilityClass::Compatible) => "compatible",
            Ok(v1::ContractCompatibilityClass::RequiresExplicitVersion) => {
                "requires_explicit_version"
            }
            Ok(v1::ContractCompatibilityClass::RequiresMigration) => "requires_migration",
            Ok(v1::ContractCompatibilityClass::Incompatible) => "incompatible",
            _ => return Err(S::Error::custom("invalid compatibility class")),
        };
        let mut map = serializer.serialize_map(None)?;
        if let Some(version) = summary.parent_contract_version {
            map.serialize_entry("parent_contract_version", &version.to_string())?;
        }
        if let Some(hash) = summary.parent_bundle_hash.as_deref() {
            map.serialize_entry("parent_bundle_hash", &LowerHex(hash))?;
        }
        map.serialize_entry("overall", overall)?;
        map.serialize_entry(
            "code_counts",
            &CompatibilityCodeCounts(&summary.code_counts),
        )?;
        map.end()
    }
}

struct CompatibilityCodeCounts<'a>(&'a [v1::ContractCompatibilityCodeCount]);

impl Serialize for CompatibilityCodeCounts<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for count in self.0 {
            sequence.serialize_element(&CompatibilityCodeCountDto(count))?;
        }
        sequence.end()
    }
}

struct CompatibilityCodeCountDto<'a>(&'a v1::ContractCompatibilityCodeCount);

impl Serialize for CompatibilityCodeCountDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("code", &self.0.code)?;
        map.serialize_entry("count", &self.0.count)?;
        map.end()
    }
}

#[derive(Serialize)]
struct ExpectedVersionMismatch<'a> {
    status: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    actual_active_version: Option<String>,
}

#[derive(Serialize)]
struct ExecutionDto<'a> {
    status: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_sequence: Option<String>,
    contract_version: String,
    plan_hash: LowerHex<'a>,
    outcome_type: &'a str,
    outcome: OutputValue<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome_fields: Option<std::collections::BTreeMap<String, OutputValue<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provenance_uri: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    durability_mode: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    outcome_uri: Option<&'a str>,
}

impl<'a> ExecutionDto<'a> {
    fn from_response(response: &'a v1::ExecuteCommandResponse) -> Option<Self> {
        use v1::execute_command_response::CompletionStatus;
        let status = match CompletionStatus::try_from(response.status).ok()? {
            CompletionStatus::Committed => "committed",
            CompletionStatus::Replayed => "replayed",
            CompletionStatus::ExecutedReadOnly => "executed_read_only",
            CompletionStatus::Unspecified => return None,
        };
        Some(Self {
            status,
            commit_sequence: (status != "executed_read_only")
                .then(|| response.commit_sequence.to_string()),
            contract_version: response.contract_version.to_string(),
            plan_hash: LowerHex(&response.plan_hash),
            outcome_type: &response.outcome_type,
            outcome: OutputValue(response.outcome.as_ref()?),
            outcome_fields: None,
            provenance_uri: (!response.provenance_uri.is_empty())
                .then_some(response.provenance_uri.as_str()),
            durability_mode: (!response.durability_mode.is_empty())
                .then_some(response.durability_mode.as_str()),
            outcome_uri: response.outcome_uri.as_deref(),
        })
    }
}

#[derive(Serialize)]
struct FoundExecution<'a> {
    status: &'a str,
    outcome: ExecutionDto<'a>,
}

#[derive(Serialize)]
struct EntityFound<'a> {
    status: &'a str,
    entity_key: PaddedBytes<'a>,
    entity_version: String,
    written_by_contract_version: String,
    fields: OutputRecord<'a>,
}

#[derive(Serialize)]
struct CommitFound<'a> {
    status: &'a str,
    commit: CommitDto<'a>,
    history_incarnation: String,
}

struct CommitDto<'a>(&'a v1::Commit);

impl Serialize for CommitDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let commit = self.0;
        let actor = commit
            .actor
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing actor"))?;
        let logical_time = commit
            .logical_time
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing logical time"))?;
        let outcome = commit
            .outcome
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing outcome"))?;
        let durability = command_durability(commit.durability)
            .ok_or_else(|| S::Error::custom("invalid durability"))?;
        let mut map = serializer.serialize_map(Some(16))?;
        map.serialize_entry("commit_sequence", &commit.commit_sequence.to_string())?;
        map.serialize_entry(
            "admission_request_id",
            &UuidText(&commit.admission_request_id),
        )?;
        map.serialize_entry("contract_lineage", &commit.contract_lineage)?;
        map.serialize_entry("contract_version", &commit.contract_version.to_string())?;
        map.serialize_entry("command_id", &commit.command_id)?;
        map.serialize_entry("plan_hash", &LowerHex(&commit.plan_hash))?;
        map.serialize_entry(
            "canonical_input_hash",
            &LowerHex(&commit.canonical_input_hash),
        )?;
        map.serialize_entry("actor", &ActorDto(actor))?;
        map.serialize_entry("logical_time", &TimestampDto(logical_time))?;
        map.serialize_entry("partition_hash", &LowerHex(&commit.partition_hash))?;
        map.serialize_entry("conflict_hashes", &Hashes(&commit.conflict_hashes))?;
        map.serialize_entry(
            "affected_entities",
            &AffectedEntities(&commit.affected_entities),
        )?;
        map.serialize_entry("events", &DurableEvents(&commit.events))?;
        map.serialize_entry("outcome", &DeclaredOutcomeDto(outcome))?;
        map.serialize_entry("provenance_uri", &commit.provenance_uri)?;
        map.serialize_entry("durability", durability)?;
        map.end()
    }
}

struct ActorDto<'a>(&'a v1::AdmittedActor);

impl Serialize for ActorDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let actor = self.0;
        let kind = actor_kind(actor.actor_kind).ok_or_else(|| S::Error::custom("actor kind"))?;
        let scope = actor
            .tenant_scope
            .as_ref()
            .ok_or_else(|| S::Error::custom("tenant scope"))?;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("principal_id", &actor.principal_id)?;
        map.serialize_entry("actor_kind", kind)?;
        map.serialize_entry("tenant_scope", &TenantScopeDto(scope))?;
        if let Some(session) = actor.agent_session_id.as_ref() {
            map.serialize_entry("agent_session_id", &UuidText(session))?;
        }
        map.end()
    }
}

struct TenantScopeDto<'a>(&'a v1::TenantScope);

impl Serialize for TenantScopeDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use v1::tenant_scope::Scope;
        let mut map = serializer.serialize_map(None)?;
        match self.0.scope.as_ref() {
            Some(Scope::Global(_)) => map.serialize_entry("type", "global")?,
            Some(Scope::TenantId(id)) => {
                map.serialize_entry("type", "tenant")?;
                map.serialize_entry("tenant_id", id)?;
            }
            None => return Err(S::Error::custom("missing tenant scope")),
        }
        map.end()
    }
}

struct TimestampDto<'a>(&'a v1::Timestamp);

impl Serialize for TimestampDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("seconds", &self.0.seconds.to_string())?;
        map.serialize_entry("nanos", &self.0.nanos)?;
        map.end()
    }
}

struct Hashes<'a>(&'a [Vec<u8>]);

impl Serialize for Hashes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for hash in self.0 {
            sequence.serialize_element(&LowerHex(hash))?;
        }
        sequence.end()
    }
}

struct AffectedEntities<'a>(&'a [v1::AffectedEntity]);

impl Serialize for AffectedEntities<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for entity in self.0 {
            sequence.serialize_element(&AffectedEntityDto(entity))?;
        }
        sequence.end()
    }
}

struct AffectedEntityDto<'a>(&'a v1::AffectedEntity);

impl Serialize for AffectedEntityDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("entity_key", &PaddedBytes(&self.0.entity_key))?;
        map.serialize_entry("entity_version", &self.0.entity_version.to_string())?;
        map.end()
    }
}

struct DurableEvents<'a>(&'a [v1::DurableEvent]);

impl Serialize for DurableEvents<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for event in self.0 {
            sequence.serialize_element(&DurableEventDto(event))?;
        }
        sequence.end()
    }
}

struct DurableEventDto<'a>(&'a v1::DurableEvent);

impl Serialize for DurableEventDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let event = self.0;
        let id = event
            .event_id
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing event ID"))?;
        let payload = event
            .payload
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing event payload"))?;
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("event_id", &EventIdDto(id))?;
        map.serialize_entry("event_type_id", &event.event_type_id)?;
        map.serialize_entry("payload", &OutputRecord(payload))?;
        map.end()
    }
}

struct EventIdDto<'a>(&'a v1::EventId);

impl Serialize for EventIdDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("commit_sequence", &self.0.commit_sequence.to_string())?;
        map.serialize_entry("event_ordinal", &self.0.event_ordinal)?;
        map.end()
    }
}

struct DeclaredOutcomeDto<'a>(&'a v1::DeclaredOutcome);

impl Serialize for DeclaredOutcomeDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let value = self
            .0
            .value
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing declared outcome"))?;
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("outcome_id", &self.0.outcome_id)?;
        map.serialize_entry("outcome_name", &self.0.outcome_name)?;
        map.serialize_entry("value", &OutputRecord(value))?;
        map.end()
    }
}

fn actor_kind(value: i32) -> Option<&'static str> {
    match v1::ActorKind::try_from(value).ok()? {
        v1::ActorKind::Human => Some("human"),
        v1::ActorKind::Agent => Some("agent"),
        v1::ActorKind::Service => Some("service"),
        v1::ActorKind::Unspecified => None,
    }
}

fn command_durability(value: i32) -> Option<&'static str> {
    match v1::CommandDurability::try_from(value).ok()? {
        v1::CommandDurability::Synchronous => Some("sync"),
        v1::CommandDurability::Group => Some("group"),
        v1::CommandDurability::Unspecified => None,
    }
}

#[derive(Serialize)]
struct ProjectionReady<'a> {
    status: &'a str,
    rows: ProjectionRows<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_cursor: Option<PaddedBytes<'a>>,
    observed_fence: ProjectionFence<'a>,
    frontier: Frontier<'a>,
}

struct ProjectionRows<'a>(&'a [v1::ProjectionRow]);

impl Serialize for ProjectionRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for row in self.0 {
            sequence.serialize_element(&ProjectionRowDto(row))?;
        }
        sequence.end()
    }
}

struct ProjectionRowDto<'a>(&'a v1::ProjectionRow);

impl Serialize for ProjectionRowDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let values = self
            .0
            .values
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing projection row values"))?;
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("group", &ProjectionGroup(&self.0.group))?;
        map.serialize_entry("values", &OutputRecord(values))?;
        map.end()
    }
}

struct ProjectionGroup<'a>(&'a [v1::Value]);

impl Serialize for ProjectionGroup<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for value in self.0 {
            sequence.serialize_element(&OutputValue(value))?;
        }
        sequence.end()
    }
}

struct ProjectionFence<'a>(&'a v1::ProjectionPageFence);

impl Serialize for ProjectionFence<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let identity = self
            .0
            .identity
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing projection identity"))?;
        let frontier = self
            .0
            .frontier
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing projection fence frontier"))?;
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("identity", &ProjectionIdentityDto(identity))?;
        map.serialize_entry("generation", &self.0.generation.to_string())?;
        map.serialize_entry("frontier", &Frontier(frontier))?;
        map.end()
    }
}

struct ProjectionIdentityDto<'a>(&'a v1::ProjectionIdentity);

impl Serialize for ProjectionIdentityDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(3))?;
        map.serialize_entry("contract_lineage", &self.0.contract_lineage)?;
        map.serialize_entry("projection_id", &self.0.projection_id)?;
        map.serialize_entry(
            "projection_plan_hash",
            &LowerHex(&self.0.projection_plan_hash),
        )?;
        map.end()
    }
}

struct Frontier<'a>(&'a v1::FrontierPosition);

impl Serialize for Frontier<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use v1::frontier_position::Position;
        let mut map = serializer.serialize_map(None)?;
        match self.0.position.as_ref() {
            Some(Position::BeforeFirst(_)) => map.serialize_entry("type", "before_first")?,
            Some(Position::AppliedThrough(sequence)) => {
                map.serialize_entry("type", "applied_through")?;
                map.serialize_entry("sequence", &sequence.to_string())?;
            }
            None => return Err(S::Error::custom("missing frontier")),
        }
        map.end()
    }
}

#[derive(Serialize)]
struct ProjectionWait<'a> {
    status: &'a str,
    required_sequence: String,
    current: Frontier<'a>,
}

#[derive(Serialize)]
struct ProjectionDegraded<'a> {
    status: &'a str,
    current: Frontier<'a>,
    reason: ProjectionReason<'a>,
}

struct ProjectionReason<'a>(&'a v1::ProjectionUnavailableReason);

impl Serialize for ProjectionReason<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use v1::projection_unavailable_reason::Reason;
        let mut map = serializer.serialize_map(None)?;
        match self.0.reason.as_ref() {
            Some(Reason::Building(_)) => map.serialize_entry("type", "building")?,
            Some(Reason::Rebuilding(_)) => map.serialize_entry("type", "rebuilding")?,
            Some(Reason::Failure(code)) => {
                map.serialize_entry("type", "failure")?;
                map.serialize_entry(
                    "code",
                    projection_failure(*code)
                        .ok_or_else(|| S::Error::custom("projection failure"))?,
                )?;
            }
            None => return Err(S::Error::custom("projection unavailable reason")),
        }
        map.end()
    }
}

#[derive(Serialize)]
struct ProjectionInvalid<'a> {
    status: &'a str,
    reason: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    retained_sequence: Option<String>,
}

fn projection_failure(value: i32) -> Option<&'static str> {
    match v1::ProjectionFailureCode::try_from(value).ok()? {
        v1::ProjectionFailureCode::ArithmeticOverflow => Some("arithmetic_overflow"),
        v1::ProjectionFailureCode::MalformedDurableEvent => Some("malformed_durable_event"),
        v1::ProjectionFailureCode::MissingCommit => Some("missing_commit"),
        v1::ProjectionFailureCode::PlanOrSchemaUnavailable => Some("plan_or_schema_unavailable"),
        v1::ProjectionFailureCode::ProjectionStateIntegrity => Some("projection_state_integrity"),
        v1::ProjectionFailureCode::HardLimitExceeded => Some("hard_limit_exceeded"),
        v1::ProjectionFailureCode::SourceUnavailable => Some("source_unavailable"),
        v1::ProjectionFailureCode::Unspecified => None,
    }
}

#[derive(Serialize)]
struct BootstrapCreated<'a> {
    status: &'a str,
    transition: CapabilityTransitionDto<'a>,
    bearer_retained: bool,
}

#[derive(Serialize)]
struct NormalCreated<'a> {
    status: &'a str,
    transition: CapabilityTransitionDto<'a>,
    credential_retained: bool,
}

#[derive(Serialize)]
struct AlreadyCreated<'a> {
    status: &'a str,
    identity: CapabilityIdentityDto<'a>,
}

#[derive(Serialize)]
struct RevokeResult<'a> {
    status: &'a str,
    transition: CapabilityTransitionDto<'a>,
}

struct CapabilityTransitionDto<'a>(&'a v1::CapabilityTransition);

impl Serialize for CapabilityTransitionDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let identity = self
            .0
            .identity
            .as_ref()
            .ok_or_else(|| S::Error::custom("missing capability identity"))?;
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("identity", &CapabilityIdentityDto(identity))?;
        map.serialize_entry(
            "administration_sequence",
            &self.0.administration_sequence.to_string(),
        )?;
        map.end()
    }
}

struct CapabilityIdentityDto<'a>(&'a v1::CapabilityIdentity);

impl Serialize for CapabilityIdentityDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("capability_id", &UuidText(&self.0.capability_id))?;
        map.serialize_entry("revision", &self.0.revision.to_string())?;
        map.end()
    }
}

#[derive(Serialize)]
struct MaintenanceOperationDto<'a> {
    status: &'a str,
    maintenance_operation_id: String,
    kind: &'static str,
    /// Absent exactly for the selector-free storage scrub (ADR-0203).
    #[serde(skip_serializing_if = "Option::is_none")]
    backup_name: Option<&'a str>,
    input_hash: LowerHex<'a>,
    phase: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    archive_restore: Option<ArchiveRestoreDto<'a>>,
    /// ADR-0404: present exactly with the `unsupported_format` failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    format_refusal: Option<FormatRefusalDto>,
}

/// The `RDB-FORMAT-0101` refusal of a restore whose backup or archive another
/// release's format wrote (ADR-0404): both identities, the action and its fix
/// token (ADR-0399, ADR-0401), and no path or stored value.
#[derive(Serialize)]
struct FormatRefusalDto {
    code: &'static str,
    reason: &'static str,
    retained: String,
    binary: String,
    action: &'static str,
    fix: &'static str,
}

impl FormatRefusalDto {
    fn new(refusal: &v1::OfflineMaintenanceFormatRefusal) -> Option<Self> {
        if refusal.retained_epoch == 0 || refusal.binary_epoch == 0 {
            return None;
        }
        let retained = (refusal.retained_epoch, refusal.retained_writer);
        let binary = (refusal.binary_epoch, refusal.binary_writer);
        let (action, fix) =
            match v1::OfflineMaintenanceFormatAction::try_from(refusal.action).ok()? {
                v1::OfflineMaintenanceFormatAction::UseNewerRelease if retained > binary => (
                    "use_newer_release",
                    "run_the_newer_release_that_wrote_this_database",
                ),
                v1::OfflineMaintenanceFormatAction::CreateNewDatabase if retained < binary => (
                    "create_new_database",
                    "create_a_new_database_with_this_release",
                ),
                _ => return None,
            };
        Some(Self {
            code: "RDB-FORMAT-0101",
            reason: "unsupported_format",
            retained: format!("alpha-{}.{}", retained.0, retained.1),
            binary: format!("alpha-{}.{}", binary.0, binary.1),
            action,
            fix,
        })
    }

    fn human_line(&self, command: CommandIdentity) -> String {
        format!(
            "{}: {} {}: retained={} binary={} action={} fix={}",
            command.as_str(),
            self.code,
            self.reason,
            self.retained,
            self.binary,
            self.action,
            self.fix
        )
    }
}

#[derive(Serialize)]
struct InstallationFailureDto {
    stage: &'static str,
    code: &'static str,
    next_action: &'static str,
}

#[derive(Serialize)]
struct InstallationObservationDto<'a> {
    status: &'a str,
    campaign_id: String,
    plan_hash: LowerHex<'a>,
    contract_lineage: &'a str,
    phase: &'static str,
    completed_stages: Vec<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_stage: Option<&'static str>,
    next_action: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<InstallationFailureDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    receipt_hash: Option<LowerHex<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    receipt: Option<serde_json::Value>,
}

impl<'a> InstallationObservationDto<'a> {
    fn new(
        status: &'a str,
        observation: &'a v1::ApplicationInstallationObservation,
        canonical_receipt: &'a [u8],
    ) -> Option<Self> {
        if observation.plan_hash.len() != 32 || observation.contract_lineage.is_empty() {
            return None;
        }
        let phase = installation_phase(observation.phase)?;
        let completed_stages = observation
            .completed_stages
            .iter()
            .copied()
            .map(installation_stage)
            .collect::<Option<Vec<_>>>()?;
        let next_stage = if observation.next_stage == 0 {
            None
        } else {
            Some(installation_stage(observation.next_stage)?)
        };
        let next_action = installation_next_action(observation.next_action)?;
        let failure = match observation.failure.as_ref() {
            Some(failure) => Some(InstallationFailureDto {
                stage: installation_stage(failure.stage)?,
                code: installation_failure_code(failure.code)?,
                next_action: installation_next_action(failure.next_action)?,
            }),
            None => None,
        };
        let receipt_hash = match observation.receipt_hash.as_slice() {
            [] => None,
            hash if hash.len() == 32 => Some(LowerHex(hash)),
            _ => return None,
        };
        let receipt = if canonical_receipt.is_empty() {
            None
        } else {
            Some(serde_json::from_slice(canonical_receipt).ok()?)
        };
        if (phase == "partial") != failure.is_some()
            || (phase == "installed") != receipt_hash.is_some()
            || receipt_hash.is_some() != receipt.is_some()
        {
            return None;
        }
        Some(Self {
            status,
            campaign_id: format_uuid(&observation.campaign_id)?,
            plan_hash: LowerHex(&observation.plan_hash),
            contract_lineage: &observation.contract_lineage,
            phase,
            completed_stages,
            next_stage,
            next_action,
            failure,
            receipt_hash,
            receipt,
        })
    }
}

fn installation_stage(value: i32) -> Option<&'static str> {
    match v1::ApplicationInstallationStage::try_from(value).ok()? {
        v1::ApplicationInstallationStage::Preflight => Some("preflight"),
        v1::ApplicationInstallationStage::Contract => Some("contract"),
        v1::ApplicationInstallationStage::Migration => Some("migration"),
        v1::ApplicationInstallationStage::QueryModules => Some("query_modules"),
        v1::ApplicationInstallationStage::ReactiveModules => Some("reactive_modules"),
        v1::ApplicationInstallationStage::Roles => Some("roles"),
        v1::ApplicationInstallationStage::Reimport => Some("reimport"),
        v1::ApplicationInstallationStage::Credentials => Some("credentials"),
        v1::ApplicationInstallationStage::DriverProof => Some("driver_proof"),
        v1::ApplicationInstallationStage::Seeds => Some("seeds"),
        v1::ApplicationInstallationStage::Receipt => Some("receipt"),
        v1::ApplicationInstallationStage::Unspecified => None,
    }
}

fn installation_phase(value: i32) -> Option<&'static str> {
    match v1::ApplicationInstallationPhase::try_from(value).ok()? {
        v1::ApplicationInstallationPhase::Running => Some("running"),
        v1::ApplicationInstallationPhase::Partial => Some("partial"),
        v1::ApplicationInstallationPhase::Installed => Some("installed"),
        v1::ApplicationInstallationPhase::Unspecified => None,
    }
}

fn installation_failure_code(value: i32) -> Option<&'static str> {
    match v1::ApplicationInstallationFailureCode::try_from(value).ok()? {
        v1::ApplicationInstallationFailureCode::LocalArtifactMismatch => {
            Some("local_artifact_mismatch")
        }
        v1::ApplicationInstallationFailureCode::RemoteIdentityMismatch => {
            Some("remote_identity_mismatch")
        }
        v1::ApplicationInstallationFailureCode::MigrationGateRequired => {
            Some("migration_gate_required")
        }
        v1::ApplicationInstallationFailureCode::RoleWideningApprovalRequired => {
            Some("role_widening_approval_required")
        }
        v1::ApplicationInstallationFailureCode::ReimportPartial => Some("reimport_partial"),
        v1::ApplicationInstallationFailureCode::CredentialDestinationOccupied => {
            Some("credential_destination_occupied")
        }
        v1::ApplicationInstallationFailureCode::DriverProofFailed => Some("driver_proof_failed"),
        v1::ApplicationInstallationFailureCode::SeedPartial => Some("seed_partial"),
        v1::ApplicationInstallationFailureCode::AuthorizationDenied => Some("authorization_denied"),
        v1::ApplicationInstallationFailureCode::ServiceUnavailable => Some("service_unavailable"),
        v1::ApplicationInstallationFailureCode::Unspecified => None,
    }
}

fn installation_next_action(value: i32) -> Option<&'static str> {
    match v1::ApplicationInstallationNextAction::try_from(value).ok()? {
        v1::ApplicationInstallationNextAction::ValidateLocalArtifacts => {
            Some("validate_local_artifacts")
        }
        v1::ApplicationInstallationNextAction::DeployContract => Some("deploy_contract"),
        v1::ApplicationInstallationNextAction::ApplyMigration => Some("apply_migration"),
        v1::ApplicationInstallationNextAction::DeployQueryModules => Some("deploy_query_modules"),
        v1::ApplicationInstallationNextAction::DeployReactiveModules => {
            Some("deploy_reactive_modules")
        }
        v1::ApplicationInstallationNextAction::ReconcileRoles => Some("reconcile_roles"),
        v1::ApplicationInstallationNextAction::ReimportApplication => Some("reimport_application"),
        v1::ApplicationInstallationNextAction::RotateCredentials => Some("rotate_credentials"),
        v1::ApplicationInstallationNextAction::ProveDrivers => Some("prove_drivers"),
        v1::ApplicationInstallationNextAction::RunSeeds => Some("run_seeds"),
        v1::ApplicationInstallationNextAction::SealReceipt => Some("seal_receipt"),
        v1::ApplicationInstallationNextAction::None => Some("none"),
        v1::ApplicationInstallationNextAction::Unspecified => None,
    }
}

struct ArchiveRestoreDto<'a>(&'a v1::ArchiveRestoreObservation);
impl Serialize for ArchiveRestoreDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let archive = self.0;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("archive_name", &archive.archive_name)?;
        map.serialize_entry(
            "stop",
            if archive.stop_at_sequence.is_some() {
                "at_sequence"
            } else {
                "last_archived"
            },
        )?;
        if let Some(sequence) = archive.stop_at_sequence {
            map.serialize_entry("stop_at_sequence", &sequence.to_string())?;
        }
        if let Some(backup) = &archive.backup_frontier {
            map.serialize_entry(
                "backup_application_frontier",
                &Frontier(
                    backup
                        .application
                        .as_ref()
                        .ok_or_else(|| S::Error::custom("archive backup frontier"))?,
                ),
            )?;
        }
        if let Some(restored) = &archive.restored_frontier {
            map.serialize_entry("restored_frontier", &ReplicationFrontierDto(restored))?;
        }
        map.end()
    }
}

impl<'a> MaintenanceOperationDto<'a> {
    fn new(status: &'a str, operation: &'a v1::OfflineMaintenanceOperation) -> Option<Self> {
        let kind = match v1::OfflineMaintenanceOperationKind::try_from(operation.kind).ok()? {
            v1::OfflineMaintenanceOperationKind::CreateBackup => "create_backup",
            v1::OfflineMaintenanceOperationKind::RestoreBackup => "restore_backup",
            v1::OfflineMaintenanceOperationKind::RetireBackup => "retire_backup",
            v1::OfflineMaintenanceOperationKind::StorageScrub => "storage_scrub",
            v1::OfflineMaintenanceOperationKind::Unspecified => return None,
        };
        let phase = match v1::OfflineMaintenancePhase::try_from(operation.phase).ok()? {
            v1::OfflineMaintenancePhase::Accepted => "accepted",
            v1::OfflineMaintenancePhase::Draining => "draining",
            v1::OfflineMaintenancePhase::Offline => "offline",
            v1::OfflineMaintenancePhase::ArtifactPublished => "artifact_published",
            v1::OfflineMaintenancePhase::Validating => "validating",
            v1::OfflineMaintenancePhase::Succeeded => "succeeded",
            v1::OfflineMaintenancePhase::FailedClosed => "failed_closed",
            v1::OfflineMaintenancePhase::Unspecified => return None,
        };
        let failure = match v1::OfflineMaintenanceFailureClass::try_from(operation.failure).ok()? {
            v1::OfflineMaintenanceFailureClass::Unspecified => None,
            v1::OfflineMaintenanceFailureClass::QuiescenceFailed => Some("quiescence_failed"),
            v1::OfflineMaintenanceFailureClass::ArtifactUnavailable => Some("artifact_unavailable"),
            v1::OfflineMaintenanceFailureClass::ArtifactInvalid => Some("artifact_invalid"),
            v1::OfflineMaintenanceFailureClass::StagedAuthorizationFailed => {
                Some("staged_authorization_failed")
            }
            v1::OfflineMaintenanceFailureClass::StorageUnavailable => Some("storage_unavailable"),
            v1::OfflineMaintenanceFailureClass::ValidationFailed => Some("validation_failed"),
            v1::OfflineMaintenanceFailureClass::ReceiptUnavailable => Some("receipt_unavailable"),
            v1::OfflineMaintenanceFailureClass::InternalFailure => Some("internal_failure"),
            v1::OfflineMaintenanceFailureClass::UnsupportedFormat => Some("unsupported_format"),
        };
        // ADR-0404: the refusal detail accompanies exactly its failure class,
        // on a restore, and must be self-consistent to be rendered at all.
        let format_refusal = match &operation.format_refusal {
            None if failure == Some("unsupported_format") => return None,
            None => None,
            Some(_) if failure != Some("unsupported_format") || kind != "restore_backup" => {
                return None;
            }
            Some(refusal) => Some(FormatRefusalDto::new(refusal)?),
        };
        if operation.input_hash.len() != 32
            || (phase == "failed_closed") != failure.is_some()
            || (kind == "storage_scrub") != operation.backup_name.is_empty()
        {
            return None;
        }
        Some(Self {
            status,
            maintenance_operation_id: format_uuid(&operation.operation_id)?,
            kind,
            backup_name: (kind != "storage_scrub").then_some(operation.backup_name.as_str()),
            input_hash: LowerHex(&operation.input_hash),
            phase,
            failure,
            archive_restore: operation.archive_restore.as_ref().map(ArchiveRestoreDto),
            format_refusal,
        })
    }

    /// The terminal for this operation: an unsupported-format refusal is the
    /// `RDB-FORMAT-0101` domain failure with exit code 1 (ADR-0404), every
    /// other failed-closed observation is the `maintenance_failed_closed`
    /// domain failure with exit code 1 (ADR-0404 Amendment 3), and every
    /// other observation is a success.
    fn terminal(self, command: CommandIdentity, status: &str) -> Terminal {
        let Some(refusal) = &self.format_refusal else {
            let Some(failure) = self.failure else {
                return success(command, status, &self);
            };
            let code = "maintenance_failed_closed";
            let human = format!("{}: {code}: failure={failure}", command.as_str());
            return Terminal::new(
                command,
                false,
                &DomainError {
                    kind: "domain",
                    code,
                    message: domain_failure_message(code),
                    details: &self,
                },
                human,
                true,
                1,
            );
        };
        let human = refusal.human_line(command);
        let code = "unsupported_format";
        Terminal::new(
            command,
            false,
            &DomainError {
                kind: "domain",
                code,
                message: domain_failure_message(code),
                details: &self,
            },
            human,
            true,
            1,
        )
    }
}

#[derive(Serialize)]
struct MigrationOperationDto<'a> {
    status: &'a str,
    migration_operation_id: String,
    kind: &'static str,
    contract_lineage: &'a str,
    input_hash: LowerHex<'a>,
    parent_bundle_hash: LowerHex<'a>,
    candidate_bundle_hash: LowerHex<'a>,
    migration_bundle_hash: LowerHex<'a>,
    phase: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<&'static str>,
    #[serde(skip_serializing_if = "str::is_empty")]
    backup_name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    backup_manifest_hash: Option<LowerHex<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    online_phase: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checked_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    changed_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delta_commits_applied: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lag_commits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    catch_up_lagging: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    followers_stage_ready: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    followers_prepared: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    followers_required: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    proposal_attempts: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_withdrawal: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    client_cutover_notice: Option<&'static str>,
}

impl<'a> MigrationOperationDto<'a> {
    fn new(status: &'a str, operation: &'a v1::ContractMigrationOperation) -> Option<Self> {
        let kind = match v1::ContractMigrationOperationKind::try_from(operation.kind).ok()? {
            v1::ContractMigrationOperationKind::Check => "check",
            v1::ContractMigrationOperationKind::Apply => "apply",
            v1::ContractMigrationOperationKind::Unspecified => return None,
        };
        let phase = match v1::ContractMigrationPhase::try_from(operation.phase).ok()? {
            v1::ContractMigrationPhase::Accepted => "accepted",
            v1::ContractMigrationPhase::Draining => "draining",
            v1::ContractMigrationPhase::Preflight => "preflight",
            v1::ContractMigrationPhase::BackupPublished => "backup_published",
            v1::ContractMigrationPhase::Staging => "staging",
            v1::ContractMigrationPhase::Transforming => "transforming",
            v1::ContractMigrationPhase::RebuildingProjections => "rebuilding_projections",
            v1::ContractMigrationPhase::ValidatingStage => "validating_stage",
            v1::ContractMigrationPhase::Publishing => "publishing",
            v1::ContractMigrationPhase::ValidatingPublished => "validating_published",
            v1::ContractMigrationPhase::RollingBack => "rolling_back",
            v1::ContractMigrationPhase::Succeeded => "succeeded",
            v1::ContractMigrationPhase::FailedClosed => "failed_closed",
            v1::ContractMigrationPhase::FailedRolledBack => "failed_rolled_back",
            v1::ContractMigrationPhase::Unspecified => return None,
        };
        let failure = match v1::ContractMigrationFailureClass::try_from(operation.failure).ok()? {
            v1::ContractMigrationFailureClass::Unspecified => None,
            v1::ContractMigrationFailureClass::ArtifactMismatch => Some("artifact_mismatch"),
            v1::ContractMigrationFailureClass::InvalidPredecessor => Some("invalid_predecessor"),
            v1::ContractMigrationFailureClass::PendingAdmission => Some("pending_admission"),
            v1::ContractMigrationFailureClass::CapacityExhausted => Some("capacity_exhausted"),
            v1::ContractMigrationFailureClass::DiskUnavailable => Some("disk_unavailable"),
            v1::ContractMigrationFailureClass::StageCorrupt => Some("stage_corrupt"),
            v1::ContractMigrationFailureClass::PublicationUncertain => {
                Some("publication_uncertain")
            }
            v1::ContractMigrationFailureClass::PublishedValidationFailed => {
                Some("published_validation_failed")
            }
            v1::ContractMigrationFailureClass::RollbackFailed => Some("rollback_failed"),
            v1::ContractMigrationFailureClass::OperatorAborted => Some("operator_aborted"),
        };
        let failed = matches!(phase, "failed_closed" | "failed_rolled_back");
        let hashes = [
            &operation.input_hash,
            &operation.parent_bundle_hash,
            &operation.candidate_bundle_hash,
            &operation.migration_bundle_hash,
        ];
        if hashes.iter().any(|hash| hash.len() != 32)
            || failed != failure.is_some()
            || operation.backup_name.is_empty() != operation.backup_manifest_hash.is_empty()
        {
            return None;
        }
        let online_phase =
            match v1::OnlineContractMigrationPhase::try_from(operation.online_phase).ok()? {
                v1::OnlineContractMigrationPhase::Unspecified => None,
                v1::OnlineContractMigrationPhase::Snapshotting => Some("snapshotting"),
                v1::OnlineContractMigrationPhase::Backfilling => Some("backfilling"),
                v1::OnlineContractMigrationPhase::Paused => Some("paused"),
                v1::OnlineContractMigrationPhase::CatchingUp => Some("catching_up"),
                v1::OnlineContractMigrationPhase::CuttingOver => Some("cutting_over"),
                v1::OnlineContractMigrationPhase::Complete => Some("complete"),
                v1::OnlineContractMigrationPhase::FailedClosed => Some("failed_closed"),
                v1::OnlineContractMigrationPhase::Aborted => Some("aborted"),
                v1::OnlineContractMigrationPhase::Proposed => Some("proposed"),
                v1::OnlineContractMigrationPhase::Activating => Some("activating"),
            };
        let last_withdrawal = match v1::OnlineContractMigrationWithdrawal::try_from(
            operation.last_withdrawal,
        )
        .ok()?
        {
            v1::OnlineContractMigrationWithdrawal::Unspecified => None,
            v1::OnlineContractMigrationWithdrawal::Deadline => Some("deadline"),
            v1::OnlineContractMigrationWithdrawal::PrepareRefused => Some("prepare_refused"),
            v1::OnlineContractMigrationWithdrawal::Paused => Some("paused"),
            v1::OnlineContractMigrationWithdrawal::Aborted => Some("aborted"),
            v1::OnlineContractMigrationWithdrawal::MembershipChange => Some("membership_change"),
            v1::OnlineContractMigrationWithdrawal::Restart => Some("restart"),
            v1::OnlineContractMigrationWithdrawal::Superseded => Some("superseded"),
        };
        let is_online = online_phase.is_some();
        Some(Self {
            status,
            migration_operation_id: format_uuid(&operation.operation_id)?,
            kind,
            contract_lineage: &operation.contract_lineage,
            input_hash: LowerHex(&operation.input_hash),
            parent_bundle_hash: LowerHex(&operation.parent_bundle_hash),
            candidate_bundle_hash: LowerHex(&operation.candidate_bundle_hash),
            migration_bundle_hash: LowerHex(&operation.migration_bundle_hash),
            phase,
            failure,
            backup_name: &operation.backup_name,
            backup_manifest_hash: (!operation.backup_manifest_hash.is_empty())
                .then_some(LowerHex(&operation.backup_manifest_hash)),
            online_phase,
            checked_rows: is_online.then_some(operation.checked_rows),
            changed_rows: is_online.then_some(operation.changed_rows),
            delta_commits_applied: is_online.then_some(operation.delta_commits_applied),
            lag_commits: is_online.then_some(operation.lag_commits),
            catch_up_lagging: is_online.then_some(operation.catch_up_lagging),
            followers_stage_ready: is_online.then_some(operation.followers_stage_ready),
            followers_prepared: is_online.then_some(operation.followers_prepared),
            followers_required: is_online.then_some(operation.followers_required),
            proposal_attempts: is_online.then_some(operation.proposal_attempts),
            last_withdrawal,
            client_cutover_notice: None,
        })
    }
}

#[derive(Serialize)]
struct PreBootstrapHealth<'a> {
    status: &'a str,
    database: &'a str,
    audience: &'a str,
    lifecycle: &'a str,
    liveness: bool,
    readiness: bool,
}

#[derive(Serialize)]
struct AuthenticatedHealth<'a> {
    status: &'a str,
    database: &'a str,
    audience: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_contract_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_commit_sequence: Option<String>,
    history_incarnation: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    database_id: Option<UuidText<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    leadership_epoch: Option<String>,
    components: HealthComponents<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    storage_scrub: Option<StorageScrubDto<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    projection_source_findings: Option<ProjectionSourceFindingsDto<'a>>,
    started_at: TimestampDto<'a>,
    build: BuildDto<'a>,
}

/// ADR-0203's background-scrub member: the closed state and, only when failed,
/// the incident identity an operator correlates with trusted diagnostics.
struct StorageScrubDto<'a>(&'a v1::StorageScrubHealth);

impl Serialize for StorageScrubDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let state = match v1::StorageScrubHealthState::try_from(self.0.state) {
            Ok(v1::StorageScrubHealthState::Pending) => "pending",
            Ok(v1::StorageScrubHealthState::Running) => "running",
            Ok(v1::StorageScrubHealthState::Complete) => "complete",
            Ok(v1::StorageScrubHealthState::Failed) => "failed",
            Ok(v1::StorageScrubHealthState::Cancelled) => "cancelled",
            _ => return Err(S::Error::custom("storage scrub state")),
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("state", state)?;
        if let Some(bytes) = &self.0.incident_id {
            let incident = <[u8; 16]>::try_from(bytes.as_slice())
                .ok()
                .and_then(|bytes| riffdb_types::IncidentId::from_bytes(bytes).ok())
                .ok_or_else(|| S::Error::custom("storage scrub incident"))?;
            map.serialize_entry("incident_id", &incident.to_string())?;
        }
        map.end()
    }
}

struct ProjectionSourceFindingsDto<'a>(&'a [v1::ProjectionSourceFinding]);

impl Serialize for ProjectionSourceFindingsDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for finding in self.0 {
            seq.serialize_element(&ProjectionSourceFindingDto(finding))?;
        }
        seq.end()
    }
}

struct ProjectionSourceFindingDto<'a>(&'a v1::ProjectionSourceFinding);

impl Serialize for ProjectionSourceFindingDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let kind = match v1::ProjectionSourceFindingKind::try_from(self.0.kind) {
            Ok(v1::ProjectionSourceFindingKind::SelectedSourceBudgetExceeded) => {
                "selected_source_budget_exceeded"
            }
            Ok(v1::ProjectionSourceFindingKind::TotalSourceTableBudgetExceeded) => {
                "total_source_table_budget_exceeded"
            }
            Ok(v1::ProjectionSourceFindingKind::SourceUnavailable) => "source_unavailable",
            _ => return Err(S::Error::custom("projection source finding kind")),
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("contract_lineage", &self.0.contract_lineage)?;
        map.serialize_entry("projection_id", &self.0.projection_id)?;
        map.serialize_entry(
            "projection_plan_hash",
            &LowerHex(&self.0.projection_plan_hash),
        )?;
        map.serialize_entry("kind", kind)?;
        if self.0.budget_limit_bytes > 0 {
            map.serialize_entry("budget_limit_bytes", &self.0.budget_limit_bytes.to_string())?;
        }
        map.end()
    }
}

struct HealthComponents<'a>(&'a [v1::HealthComponent]);

impl Serialize for HealthComponents<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for component in self.0 {
            sequence.serialize_element(&HealthComponentDto(component))?;
        }
        sequence.end()
    }
}

struct HealthComponentDto<'a>(&'a v1::HealthComponent);

impl Serialize for HealthComponentDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let component = match v1::HealthComponentKind::try_from(self.0.component) {
            Ok(v1::HealthComponentKind::AuthoritativeStorage) => "authoritative_storage",
            Ok(v1::HealthComponentKind::Catalog) => "catalog",
            Ok(v1::HealthComponentKind::CommitCoordinator) => "commit_coordinator",
            Ok(v1::HealthComponentKind::Projection) => "projection",
            Ok(v1::HealthComponentKind::Outbox) => "outbox",
            Ok(v1::HealthComponentKind::VectorStaleness) => "vector_staleness",
            Ok(v1::HealthComponentKind::Replication) => "replication",
            Ok(v1::HealthComponentKind::PromotionReceipt) => "promotion_receipt",
            Ok(v1::HealthComponentKind::Archive) => "archive",
            _ => return Err(S::Error::custom("health component")),
        };
        let status = match v1::HealthComponentStatus::try_from(self.0.status) {
            Ok(v1::HealthComponentStatus::Healthy) => "healthy",
            Ok(v1::HealthComponentStatus::Degraded) => "degraded",
            Ok(v1::HealthComponentStatus::Unavailable) => "unavailable",
            _ => return Err(S::Error::custom("health component status")),
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("component", component)?;
        map.serialize_entry("status", status)?;
        if let Some(value) = &self.0.replication {
            map.serialize_entry("replication", &ReplicationStatisticsDto(value))?;
        }
        // ADR-0379 decision 11: the standing finding of a retired promotion.
        if let Some(finding) = self.0.promotion_receipt {
            let finding = match v1::PromotionReceiptFinding::try_from(finding) {
                Ok(v1::PromotionReceiptFinding::PromotionReceiptMissing) => {
                    "promotion_receipt_missing"
                }
                Ok(v1::PromotionReceiptFinding::Acknowledged) => "acknowledged",
                _ => return Err(S::Error::custom("promotion receipt finding")),
            };
            map.serialize_entry("promotion_receipt", finding)?;
        }
        map.end()
    }
}

struct ReplicationStatisticsDto<'a>(&'a v1::ReplicationStatistics);
impl Serialize for ReplicationStatisticsDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let v = self.0;
        let role = match v1::ReplicationRole::try_from(v.role) {
            Ok(v1::ReplicationRole::Primary) => "primary",
            Ok(v1::ReplicationRole::Follower) => "follower",
            _ => return Err(S::Error::custom("replication role")),
        };
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("role", role)?;
        if let Some(value) = &v.source_frontier {
            map.serialize_entry("source_frontier", &ReplicationFrontierDto(value))?;
        }
        map.serialize_entry(
            "applied_frontier",
            &ReplicationFrontierDto(
                v.applied_frontier
                    .as_ref()
                    .ok_or_else(|| S::Error::custom("replication applied frontier"))?,
            ),
        )?;
        if let Some(value) = &v.acknowledged_frontier {
            map.serialize_entry("acknowledged_frontier", &ReplicationFrontierDto(value))?;
        }
        if let Some(value) = v.registered_followers {
            map.serialize_entry("registered_followers", &value)?;
        }
        if let Some(value) = v.application_lag_sequences {
            map.serialize_entry("application_lag_sequences", &value.to_string())?;
        }
        if let Some(value) = v.administration_lag_sequences {
            map.serialize_entry("administration_lag_sequences", &value.to_string())?;
        }
        if let Some(value) = v.journal_application_lag_sequences {
            map.serialize_entry("journal_application_lag_sequences", &value.to_string())?;
        }
        if let Some(value) = v.journal_administration_lag_sequences {
            map.serialize_entry("journal_administration_lag_sequences", &value.to_string())?;
        }
        map.end()
    }
}
struct ReplicationFrontierDto<'a>(&'a v1::ReplicationFrontier);
impl Serialize for ReplicationFrontierDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry(
            "application",
            &Frontier(
                self.0
                    .application
                    .as_ref()
                    .ok_or_else(|| S::Error::custom("replication application frontier"))?,
            ),
        )?;
        map.serialize_entry(
            "administration",
            &Frontier(
                self.0
                    .administration
                    .as_ref()
                    .ok_or_else(|| S::Error::custom("replication administration frontier"))?,
            ),
        )?;
        map.end()
    }
}

struct BuildDto<'a>(&'a v1::BuildInfo);

impl Serialize for BuildDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let build = self.0;
        let mut map = serializer.serialize_map(Some(7))?;
        map.serialize_entry("semantic_version", &build.semantic_version)?;
        map.serialize_entry("git_revision", &build.git_revision)?;
        map.serialize_entry("rust_version", &build.rust_version)?;
        map.serialize_entry("enabled_features", &build.enabled_features)?;
        map.serialize_entry("storage_format_version", &build.storage_format_version)?;
        map.serialize_entry("contract_ir_version", &build.contract_ir_version)?;
        map.serialize_entry("mcp_protocol_baseline", &build.mcp_protocol_baseline)?;
        map.end()
    }
}

struct ValidationDetails<'a>(&'a [riffdb_client_rust::ValidationIssue]);

impl Serialize for ValidationDetails<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("type", "validation")?;
        map.serialize_entry("issues", &ValidationIssues(self.0))?;
        map.end()
    }
}

struct ValidationIssues<'a>(&'a [riffdb_client_rust::ValidationIssue]);

impl Serialize for ValidationIssues<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for issue in self.0 {
            sequence.serialize_element(&ValidationIssueDto(issue))?;
        }
        sequence.end()
    }
}

struct ValidationIssueDto<'a>(&'a riffdb_client_rust::ValidationIssue);

impl Serialize for ValidationIssueDto<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("code", self.0.code().code())?;
        map.serialize_entry("path", &ValidationPath(self.0.path().segments()))?;
        map.end()
    }
}

struct ValidationPath<'a>(&'a [ValidationPathSegment]);

impl Serialize for ValidationPath<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for segment in self.0 {
            sequence.serialize_element(&ValidationPathItem(segment))?;
        }
        sequence.end()
    }
}

struct ValidationPathItem<'a>(&'a ValidationPathSegment);

impl Serialize for ValidationPathItem<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(1))?;
        match self.0 {
            ValidationPathSegment::Field(field_id) => {
                map.serialize_entry("field_id", &field_id.get())?;
            }
            ValidationPathSegment::ListIndex(index) => {
                map.serialize_entry("list_index", index)?;
            }
        }
        map.end()
    }
}

/// The active contract version, absent when the database has none
/// (ADR-0062 Amendment 2).
struct ContractMismatchDetails(Option<u64>);

impl Serialize for ContractMismatchDetails {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("type", "contract_mismatch")?;
        if let Some(version) = self.0 {
            map.serialize_entry("active_contract_version", &version.to_string())?;
        }
        map.end()
    }
}

struct ExecutionFailureDetails(&'static str);

impl Serialize for ExecutionFailureDetails {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("type", "command_execution_failed")?;
        map.serialize_entry("code", self.0)?;
        map.end()
    }
}

#[cfg(test)]
mod tests {

    // ADR-0050 backup-name amendment decision 3: a name refusal prints its
    // value-free cause in both renderings.
    #[test]
    fn a_backup_name_refusal_names_its_cause() {
        for (code, text) in [
            (
                riffdb_client_rust::ValidationCode::AlreadyExists,
                "already_exists",
            ),
            (riffdb_client_rust::ValidationCode::NotFound, "not_found"),
            (riffdb_client_rust::ValidationCode::Retired, "retired"),
        ] {
            let path = riffdb_client_rust::ValidationPath::new(vec![ValidationPathSegment::Field(
                riffdb_types::FieldId::new(3).expect("nonzero field"),
            )])
            .expect("bounded path");
            let error = PublicError::validation(riffdb_client_rust::ValidationIssues::one(
                riffdb_client_rust::ValidationIssue::new(code, path),
            ));
            let terminal = public_error(CommandIdentity::BackupRestore, &error);
            assert_eq!(terminal.exit, 1);
            assert_eq!(
                terminal.human.as_deref().expect("human renders"),
                format!("backup.restore: validation_failed: {text}")
            );
            let value: JsonValue =
                serde_json::from_slice(terminal.json_bytes().expect("json renders")).expect("json");
            assert_eq!(value["error"]["code"], "validation_failed");
            assert_eq!(value["error"]["details"]["issues"][0]["code"], text);
            assert_eq!(
                value["error"]["details"]["issues"][0]["path"],
                serde_json::json!([{"field_id": 3}])
            );
        }
    }

    // ADR-0062 Amendment 2: a mismatch with no active contract carries no
    // version and tells the operator to deploy one.
    #[test]
    fn a_contract_mismatch_without_an_active_contract_says_to_deploy_one() {
        let terminal = public_error(
            CommandIdentity::BackupCreate,
            &PublicError::no_active_contract(),
        );
        assert_eq!(terminal.exit, 1);
        assert_eq!(
            terminal.human.as_deref().expect("human renders"),
            "backup.create: contract_mismatch: no active contract; deploy one"
        );
        let value: JsonValue =
            serde_json::from_slice(terminal.json_bytes().expect("json renders")).expect("json");
        assert_eq!(value["error"]["code"], "contract_mismatch");
        assert_eq!(
            value["error"]["details"],
            serde_json::json!({"type": "contract_mismatch"})
        );
    }

    #[test]
    // req: REP-004
    fn replication_health_presentation_preserves_unknown_and_wide_sequence_lag() {
        let before = v1::FrontierPosition {
            position: Some(v1::frontier_position::Position::BeforeFirst(v1::Unit {})),
        };
        let start = v1::ReplicationFrontier {
            application: Some(before),
            administration: Some(before),
        };
        let source = v1::ReplicationFrontier {
            application: Some(v1::FrontierPosition {
                position: Some(v1::frontier_position::Position::AppliedThrough(u64::MAX)),
            }),
            ..start
        };
        for known in [false, true] {
            let component = v1::HealthComponent {
                component: v1::HealthComponentKind::Replication.into(),
                status: v1::HealthComponentStatus::Degraded.into(),
                replication: Some(v1::ReplicationStatistics {
                    role: v1::ReplicationRole::Follower.into(),
                    applied_frontier: Some(start),
                    source_frontier: known.then_some(source),
                    acknowledged_frontier: known.then_some(start),
                    application_lag_sequences: known.then_some(u64::MAX),
                    administration_lag_sequences: known.then_some(0),
                    journal_application_lag_sequences: known.then_some(u64::MAX),
                    journal_administration_lag_sequences: known.then_some(0),
                    registered_followers: None,
                }),
                promotion_receipt: None,
            };
            let output = serde_json::to_value(HealthComponentDto(&component)).unwrap();
            let progress = &output["replication"];
            assert_eq!(output["component"], "replication");
            assert_eq!(progress["role"], "follower");
            assert_eq!(
                progress["applied_frontier"]["application"],
                serde_json::json!({"type":"before_first"})
            );
            assert!(progress.get("registered_followers").is_none());
            if known {
                assert_eq!(
                    progress["source_frontier"]["application"],
                    serde_json::json!({"type":"applied_through","sequence":u64::MAX.to_string()})
                );
                assert_eq!(progress["application_lag_sequences"], u64::MAX.to_string());
                assert_eq!(progress["administration_lag_sequences"], "0");
                assert!(progress.get("acknowledged_frontier").is_some());
            } else {
                for field in [
                    "source_frontier",
                    "acknowledged_frontier",
                    "application_lag_sequences",
                    "administration_lag_sequences",
                ] {
                    assert!(progress.get(field).is_none(), "{field} remains unknown");
                }
            }
        }
    }
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::PathBuf;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use riffdb_client_rust::{
        ApplicationError, ApplicationErrorCode, ApplicationErrorContext, ApplicationOperation,
        ApplicationSourceSpan, PublicError, RequestId,
    };
    use riffdb_types::{ContractLineage, ContractVersion};
    use serde::Serialize;
    use serde_json::Value as JsonValue;

    use super::*;
    use crate::value::parse_uuid;

    #[derive(Serialize)]
    struct Status<'a> {
        status: &'a str,
    }

    #[test]
    // req: AFC-016, AFC-009
    fn an_unsupported_format_restore_renders_rdb_format_0101_with_exit_one() {
        let operation =
            |retained: (u32, u32), action, refusal: bool| v1::OfflineMaintenanceOperation {
                operation_id: parse_uuid("018f2f85-3c20-7a31-8f11-112233445566")
                    .unwrap()
                    .to_vec(),
                kind: v1::OfflineMaintenanceOperationKind::RestoreBackup as i32,
                backup_name: "baseline".into(),
                input_hash: vec![1; 32],
                phase: v1::OfflineMaintenancePhase::FailedClosed as i32,
                failure: v1::OfflineMaintenanceFailureClass::UnsupportedFormat as i32,
                archive_restore: None,
                format_refusal: refusal.then_some(v1::OfflineMaintenanceFormatRefusal {
                    retained_epoch: retained.0,
                    retained_writer: retained.1,
                    binary_epoch: 2,
                    binary_writer: 4,
                    action: action as i32,
                }),
            };
        let found = |operation| {
            render_maintenance_operation(&v1::GetOfflineMaintenanceOperationResponse {
                result: Some(
                    v1::get_offline_maintenance_operation_response::Result::Found(operation),
                ),
            })
        };
        for (retained, action, action_text, fix) in [
            (
                (3, 1),
                v1::OfflineMaintenanceFormatAction::UseNewerRelease,
                "use_newer_release",
                "run_the_newer_release_that_wrote_this_database",
            ),
            (
                (2, 3),
                v1::OfflineMaintenanceFormatAction::CreateNewDatabase,
                "create_new_database",
                "create_a_new_database_with_this_release",
            ),
        ] {
            let terminal = found(operation(retained, action, true));
            assert_eq!(terminal.exit, 1);
            assert!(terminal.failed);
            assert_eq!(
                terminal.human.as_deref().unwrap(),
                format!(
                    "backup.operation: RDB-FORMAT-0101 unsupported_format: retained=alpha-{}.{} binary=alpha-2.4 action={action_text} fix={fix}",
                    retained.0, retained.1
                )
            );
            let value: JsonValue = serde_json::from_slice(terminal.json_bytes().unwrap()).unwrap();
            assert_eq!(value["ok"], false);
            assert_eq!(value["error"]["type"], "domain");
            assert_eq!(value["error"]["code"], "unsupported_format");
            let details = &value["error"]["details"];
            assert_eq!(details["failure"], "unsupported_format");
            assert_eq!(details["format_refusal"]["code"], "RDB-FORMAT-0101");
            assert_eq!(details["format_refusal"]["action"], action_text);
            assert_eq!(details["format_refusal"]["fix"], fix);
            assert_eq!(details["format_refusal"]["binary"], "alpha-2.4");
            // A terminal start of the same operation renders the same refusal.
            let start = render_restore_maintenance_start(&v1::RestoreOfflineBackupResponse {
                disposition: v1::OfflineMaintenanceStartDisposition::Terminal as i32,
                operation: Some(operation(retained, action, true)),
                busy: None,
            });
            assert_eq!(start.exit, 1);
        }
        // The class without its detail, a contradictory remedy, or equal
        // identities never render as a success or a guessed refusal.
        for operation in [
            operation(
                (3, 1),
                v1::OfflineMaintenanceFormatAction::UseNewerRelease,
                false,
            ),
            operation(
                (3, 1),
                v1::OfflineMaintenanceFormatAction::CreateNewDatabase,
                true,
            ),
            operation(
                (2, 4),
                v1::OfflineMaintenanceFormatAction::CreateNewDatabase,
                true,
            ),
            operation(
                (3, 1),
                v1::OfflineMaintenanceFormatAction::Unspecified,
                true,
            ),
        ] {
            assert!(found(operation).json_bytes().is_none());
        }
    }

    #[test]
    // req: REC-008
    fn storage_scrub_output_has_no_backup_name_and_refuses_one() {
        let operation = |backup_name: &str| v1::OfflineMaintenanceOperation {
            operation_id: parse_uuid("018f2f85-3c20-7a31-8f11-112233445566")
                .unwrap()
                .to_vec(),
            kind: v1::OfflineMaintenanceOperationKind::StorageScrub as i32,
            backup_name: backup_name.into(),
            input_hash: vec![1; 32],
            phase: v1::OfflineMaintenancePhase::FailedClosed as i32,
            failure: v1::OfflineMaintenanceFailureClass::ValidationFailed as i32,
            archive_restore: None,
            format_refusal: None,
        };
        let terminal =
            render_storage_scrub_maintenance_start(&v1::StartOfflineStorageScrubResponse {
                disposition: v1::OfflineMaintenanceStartDisposition::Terminal as i32,
                operation: Some(operation("")),
                busy: None,
            });
        let value: JsonValue = serde_json::from_slice(terminal.json_bytes().unwrap()).unwrap();
        assert_eq!(value["command"], "storage.scrub");
        // A failed-closed scrub is the `maintenance_failed_closed` domain
        // failure with exit 1 (ADR-0404 Amendment 3).
        assert_eq!(value["ok"], false);
        assert_eq!(terminal.exit, 1);
        assert_eq!(value["error"]["code"], "maintenance_failed_closed");
        let result = &value["error"]["details"];
        assert_eq!(result["kind"], "storage_scrub");
        assert_eq!(result["status"], "terminal");
        assert_eq!(result["phase"], "failed_closed");
        assert_eq!(result["failure"], "validation_failed");
        assert!(result.get("backup_name").is_none());
        // A scrub carrying a backup name is a contradictory observation.
        let refused =
            render_storage_scrub_maintenance_start(&v1::StartOfflineStorageScrubResponse {
                disposition: v1::OfflineMaintenanceStartDisposition::Terminal as i32,
                operation: Some(operation("baseline")),
                busy: None,
            });
        assert!(
            refused.json_bytes().is_none(),
            "contradictory scrub fails rendering"
        );
    }

    #[test]
    // req: REP-007, AFC-007
    fn archive_restore_output_separates_backup_and_actual_frontiers() {
        let frontier = |sequence| v1::FrontierPosition {
            position: Some(v1::frontier_position::Position::AppliedThrough(sequence)),
        };
        let operation = v1::OfflineMaintenanceOperation {
            operation_id: parse_uuid("018f2f85-3c20-7a31-8f11-112233445566")
                .unwrap()
                .to_vec(),
            kind: v1::OfflineMaintenanceOperationKind::RestoreBackup as i32,
            backup_name: "baseline".into(),
            input_hash: vec![1; 32],
            phase: v1::OfflineMaintenancePhase::Succeeded as i32,
            failure: v1::OfflineMaintenanceFailureClass::Unspecified as i32,
            archive_restore: Some(v1::ArchiveRestoreObservation {
                archive_name: "daily".into(),
                stop_at_sequence: Some(7),
                backup_frontier: Some(v1::ArchiveBackupFrontier {
                    application: Some(frontier(3)),
                }),
                restored_frontier: Some(v1::ReplicationFrontier {
                    application: Some(frontier(7)),
                    administration: Some(frontier(2)),
                }),
            }),
            format_refusal: None,
        };
        let response = v1::RestoreArchivedBackupResponse {
            disposition: v1::OfflineMaintenanceStartDisposition::Terminal as i32,
            operation: Some(operation),
            busy: None,
        };
        let terminal = render_archive_restore_maintenance_start(&response);
        let value: JsonValue = serde_json::from_slice(terminal.json_bytes().unwrap()).unwrap();
        assert_eq!(value["command"], "storage.restore");
        let detail = &value["result"]["archive_restore"];
        assert_eq!(detail["archive_name"], "daily");
        assert_eq!(detail["stop_at_sequence"], "7");
        assert_eq!(
            detail["backup_application_frontier"],
            serde_json::to_value(Frontier(
                response
                    .operation
                    .as_ref()
                    .unwrap()
                    .archive_restore
                    .as_ref()
                    .unwrap()
                    .backup_frontier
                    .as_ref()
                    .unwrap()
                    .application
                    .as_ref()
                    .unwrap()
            ))
            .unwrap()
        );
        assert_ne!(
            detail["backup_application_frontier"],
            detail["restored_frontier"]["application"]
        );
    }

    #[test]
    fn database_workflow_commands_have_stable_machine_identities() {
        let cases = [
            (CommandIdentity::ProjectInit, "project.init"),
            (CommandIdentity::ProjectPush, "project.push"),
            (CommandIdentity::ProjectGenerate, "project.generate"),
            (CommandIdentity::AgentInit, "agent.init"),
            (CommandIdentity::ProjectStatus, "project.status"),
            (CommandIdentity::ProjectDiff, "project.diff"),
        ];

        for (command, expected) in cases {
            let terminal = success(command, "checked", &Status { status: "exact" });
            let document: JsonValue = serde_json::from_slice(
                terminal
                    .json_bytes()
                    .expect("database workflow output renders"),
            )
            .expect("database workflow output is JSON");
            assert_eq!(document["command"], expected);
        }
    }

    #[test]
    fn application_error_json_matches_the_cross_surface_fixture() {
        let trace_id = RequestId::from_bytes([
            0x01, 0x9b, 0xf6, 0xaa, 0xa6, 0x40, 0x7d, 0xe6, 0x89, 0xc9, 0x8a, 0x7f, 0x70, 0xbb,
            0xbd, 0x23,
        ])
        .expect("trace ID");
        let context = ApplicationErrorContext::empty()
            .with_contract(
                ContractLineage::new("ticketdesk").expect("lineage"),
                ContractVersion::new(18).expect("version"),
            )
            .with_operation_symbol("TicketPage".to_owned())
            .expect("symbol")
            .with_symbol_path(vec![
                "Ticket".to_owned(),
                "requester".to_owned(),
                "User.email".to_owned(),
            ])
            .expect("path")
            .with_source_span(ApplicationSourceSpan::new(20, 44).expect("span"))
            .with_trace_id(trace_id);
        let error = ApplicationError::new(
            ApplicationErrorCode::AuthorizationDenied,
            ApplicationOperation::ExecuteQuery,
            context,
            None,
        );
        let actual = serde_json::to_value(ApplicationErrorDto(&error)).expect("serialize");
        let expected: JsonValue = serde_json::from_slice(include_bytes!(
            "../../../fixtures/application-errors/authorization-ticket-page-v1.json"
        ))
        .expect("fixture");
        assert_eq!(actual, expected);
    }

    #[test]
    fn migration_operation_output_is_bounded_structured_and_value_free() {
        let operation_id =
            ContractMigrationOperationId::from_unix_milliseconds_and_random(1, [7; 10])
                .expect("operation ID");
        let operation = v1::ContractMigrationOperation {
            operation_id: operation_id.into_bytes().to_vec(),
            kind: v1::ContractMigrationOperationKind::Apply as i32,
            contract_lineage: "TicketDesk".to_owned(),
            input_hash: vec![1; 32],
            parent_bundle_hash: vec![2; 32],
            candidate_bundle_hash: vec![3; 32],
            migration_bundle_hash: vec![4; 32],
            phase: v1::ContractMigrationPhase::Succeeded as i32,
            failure: v1::ContractMigrationFailureClass::Unspecified as i32,
            backup_name: "pre-migration-operation".to_owned(),
            backup_manifest_hash: vec![5; 32],
            online_phase: v1::OnlineContractMigrationPhase::Unspecified as i32,
            checked_rows: 0,
            changed_rows: 0,
            delta_commits_applied: 0,
            lag_commits: 0,
            catch_up_lagging: false,
            followers_stage_ready: 0,
            followers_prepared: 0,
            followers_required: 0,
            proposal_attempts: 0,
            last_withdrawal: v1::OnlineContractMigrationWithdrawal::Unspecified as i32,
        };
        let dto = MigrationOperationDto::new("found", &operation).expect("checked operation");
        let json = serde_json::to_value(dto).expect("migration JSON");
        assert_eq!(json["status"], "found");
        assert_eq!(json["kind"], "apply");
        assert_eq!(json["phase"], "succeeded");
        assert_eq!(json["contract_lineage"], "TicketDesk");
        assert_eq!(json["migration_bundle_hash"], "04".repeat(32));
        assert!(json.get("failure").is_none());
        let encoded = serde_json::to_string(&json).expect("migration JSON text");
        assert!(!encoded.contains('/'));
        assert!(!encoded.contains("row"));
        assert!(!encoded.contains("credential"));

        let mut malformed = operation.clone();
        malformed.failure = v1::ContractMigrationFailureClass::StageCorrupt as i32;
        assert!(MigrationOperationDto::new("found", &malformed).is_none());

        // A quorum proposal reports its attempt, the follower counts and the
        // last withdrawal (ADR-0380 decision 17).
        let mut proposed = operation;
        proposed.phase = v1::ContractMigrationPhase::Publishing as i32;
        proposed.online_phase = v1::OnlineContractMigrationPhase::Proposed as i32;
        proposed.followers_stage_ready = 2;
        proposed.followers_prepared = 1;
        proposed.followers_required = 2;
        proposed.proposal_attempts = 3;
        proposed.last_withdrawal = v1::OnlineContractMigrationWithdrawal::Deadline as i32;
        let json = serde_json::to_value(
            MigrationOperationDto::new("found", &proposed).expect("proposed operation"),
        )
        .expect("migration JSON");
        assert_eq!(json["online_phase"], "proposed");
        assert_eq!(json["followers_stage_ready"], 2);
        assert_eq!(json["followers_prepared"], 1);
        assert_eq!(json["followers_required"], 2);
        assert_eq!(json["proposal_attempts"], 3);
        assert_eq!(json["last_withdrawal"], "deadline");
        proposed.online_phase = v1::OnlineContractMigrationPhase::Activating as i32;
        proposed.last_withdrawal = v1::OnlineContractMigrationWithdrawal::Unspecified as i32;
        let json = serde_json::to_value(
            MigrationOperationDto::new("found", &proposed).expect("activating operation"),
        )
        .expect("migration JSON");
        assert_eq!(json["online_phase"], "activating");
        assert!(json.get("last_withdrawal").is_none());
    }

    #[test]
    fn installation_output_names_only_safe_exact_campaign_progress() {
        let campaign_id =
            ApplicationInstallationCampaignId::from_unix_milliseconds_and_random(1, [6; 10])
                .expect("campaign ID");
        let response = v1::StartApplicationInstallationResponse {
            observation: Some(v1::ApplicationInstallationObservation {
                campaign_id: campaign_id.into_bytes().to_vec(),
                plan_hash: vec![9; 32],
                contract_lineage: "TicketDesk".to_owned(),
                phase: v1::ApplicationInstallationPhase::Running as i32,
                completed_stages: vec![v1::ApplicationInstallationStage::Preflight as i32],
                next_stage: v1::ApplicationInstallationStage::Contract as i32,
                next_action: v1::ApplicationInstallationNextAction::DeployContract as i32,
                failure: None,
                receipt_hash: Vec::new(),
            }),
            canonical_receipt: Vec::new(),
        };
        let terminal = render_installation_start(&response);
        let document: JsonValue =
            serde_json::from_slice(terminal.json_bytes().expect("rendered campaign"))
                .expect("campaign JSON");
        assert_eq!(document["command"], "application.install");
        assert_eq!(document["result"]["phase"], "running");
        assert_eq!(document["result"]["completed_stages"][0], "preflight");
        assert_eq!(document["result"]["next_action"], "deploy_contract");
        let encoded = serde_json::to_string(&document).expect("encoded campaign");
        for canary in ["credential", "seed_value", "/home/", "field_id"] {
            assert!(!encoded.contains(canary), "leaked {canary}");
        }

        let mut malformed = response;
        malformed
            .observation
            .as_mut()
            .expect("observation")
            .plan_hash
            .pop();
        assert!(render_installation_start(&malformed).failed);
    }

    const RESULT_FIXTURES: &[&str] = &[
        "contract.validate.valid.jsonl",
        "contract.validate.invalid_syntax.jsonl",
        "contract.validate.invalid_semantic.jsonl",
        "contract.deploy.activated.jsonl",
        "contract.deploy.already_active.jsonl",
        "contract.deploy.expected_version_mismatch_absent.jsonl",
        "contract.deploy.expected_version_mismatch_present.jsonl",
        "contract.deploy.bundle_conflict.jsonl",
        "contract.deploy.invalid_syntax.jsonl",
        "contract.deploy.incompatible_candidate.jsonl",
        "command.execute.committed.jsonl",
        "command.execute.replayed.jsonl",
        "command.execute.executed_read_only.jsonl",
        "command.outcome.not_found.jsonl",
        "command.outcome.found.jsonl",
        "entity.get.not_found.jsonl",
        "entity.get.found.jsonl",
        "commit.show.not_found.jsonl",
        "commit.show.found.jsonl",
        "projection.query.ready_no_cursor.jsonl",
        "projection.query.ready_with_cursor.jsonl",
        "projection.query.wait_timed_out.jsonl",
        "projection.query.degraded_building.jsonl",
        "projection.query.degraded_rebuilding.jsonl",
        "projection.query.degraded_failure.jsonl",
        "projection.query.invalid.jsonl",
        "capability.bootstrap.created.jsonl",
        "capability.bootstrap.replayed.jsonl",
        "capability.bootstrap.bootstrap_conflict.jsonl",
        "capability.create.created.jsonl",
        "capability.create.already_created_token_unavailable.jsonl",
        "capability.create.capability_id_conflict.jsonl",
        "capability.revoke.revoked.jsonl",
        "capability.revoke.already_revoked.jsonl",
        "capability.revoke.capability_not_found.jsonl",
        "server.health.initializing_validation.jsonl",
        "server.health.initializing_bootstrap.jsonl",
        "server.health.process_alive.jsonl",
        "server.health.ready.jsonl",
        "server.health.not_ready.jsonl",
        "server.health.degraded.jsonl",
        "backup.create.accepted.jsonl",
        "backup.restore.terminal.jsonl",
        "backup.retire.accepted.jsonl",
        "backup.operation.not_found.jsonl",
        "backup.operation.found.jsonl",
        "backup.operation.failed_closed.jsonl",
        "demo.budget.sequential.jsonl",
        "demo.budget.contention.jsonl",
        "demo.budget.same_key_replay.jsonl",
    ];

    #[test]
    fn every_result_branch_matches_its_accepted_golden() {
        for name in RESULT_FIXTURES {
            let (bytes, document) = fixture(name);
            let payload = if document["ok"] == true {
                &document["result"]
            } else {
                &document["error"]["details"]
            };
            let terminal = result_terminal(name, payload);
            assert_eq!(
                terminal.json_bytes().expect("result renders"),
                bytes,
                "{name}"
            );
            if document["ok"] == true {
                assert_eq!(terminal.exit, 0, "{name}");
                assert!(!terminal.failed, "{name}");
            } else {
                assert_eq!(terminal.exit, 1, "{name}");
                assert!(terminal.failed, "{name}");
            }
        }
    }

    #[test]
    fn every_error_and_emergency_branch_is_byte_bound_to_the_checkpoint() {
        let root = fixture_root();
        let mut covered = RESULT_FIXTURES
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<BTreeSet<_>>();
        for entry in fs::read_dir(&root).expect("fixture directory") {
            let entry = entry.expect("fixture entry");
            let name = entry.file_name().to_string_lossy().into_owned();
            if name == "manifest.tsv" || covered.contains(&name) {
                continue;
            }
            let bytes = fs::read(entry.path()).expect("fixture bytes");
            if name.ends_with(".stderr") {
                assert!(
                    bytes == OUTPUT_TOO_LARGE || bytes == OUTPUT_RENDER_FAILED,
                    "{name}"
                );
                covered.insert(name);
                continue;
            }
            let document: JsonValue = serde_json::from_slice(&bytes).expect("fixture JSON");
            assert_eq!(document["ok"], false, "{name}");
            let command = command_from_text(document["command"].as_str().expect("command"));
            let error = &document["error"];
            let exit = error_exit(error);
            let terminal = Terminal::new(
                command,
                false,
                &OrderedJson(error),
                format!(
                    "{}: {}: {}",
                    command.as_str(),
                    error["code"].as_str().expect("error code"),
                    error["message"].as_str().expect("safe message")
                ),
                true,
                exit,
            );
            assert_eq!(
                terminal.json_bytes().expect("error renders"),
                bytes,
                "{name}"
            );
            covered.insert(name);
        }
        assert_eq!(covered.len(), 104);
    }

    #[test]
    fn credential_canaries_never_enter_machine_human_or_debug_output() {
        const TOKEN: &str = "SECRET_TOKEN_CANARY_012345678901234567890123";
        const DOCUMENT: &str = "SECRET_BOOTSTRAP_DOCUMENT_CANARY";
        let terminals = [
            local_error(
                CommandIdentity::CapabilityBootstrap,
                "bootstrap_credential_invalid",
                "bootstrap credential is invalid",
            ),
            local_error(
                CommandIdentity::CapabilityCreate,
                "credential_retention_failed",
                "credential retention failed",
            ),
            client_error(
                CommandIdentity::ServerHealth,
                &ClientError::DetailsFree(DetailsFreeStatus::Unauthenticated),
            ),
        ];
        for terminal in terminals {
            let debug = format!(
                "{} {:?} {:?}",
                terminal.command.as_str(),
                terminal.json,
                terminal.human
            );
            let mut json_stdout = Vec::new();
            let mut json_stderr = Vec::new();
            let _ = terminal.emit(OutputMode::Json, &mut json_stdout, &mut json_stderr);
            for output in [debug.as_bytes(), &json_stdout, &json_stderr] {
                assert!(!contains(output, TOKEN.as_bytes()));
                assert!(!contains(output, DOCUMENT.as_bytes()));
            }
        }
    }

    /// ADR-0118 CLI sweep: both output modes pass the stable redaction
    /// marker through to the raw output bytes verbatim, alongside released
    /// values (the visible canary proves the display channel is live).
    ///
    /// The secret VALUE's absence on this surface is enforced server-side:
    /// the service release point strips secret fields before any response
    /// exists, so the wire record this renderer consumes cannot carry one
    /// (`release_point_withholds_secret_fields_from_an_enumerate_all_mask`
    /// in riffdb-service is the upstream red).
    #[test]
    fn redaction_markers_survive_machine_and_human_rendering_verbatim() {
        const VISIBLE_CANARY: &str = "wp597-cli-visible-canary-4e08";
        const MARKER: &str = "[redacted:token_hash]";
        let response = v1::GetEntityResponse {
            result: Some(v1::get_entity_response::Result::Found(v1::Entity {
                entity_key: vec![1, 2, 3],
                entity_version: 1,
                written_by_contract_version: 1,
                fields: Some(v1::ValueRecord {
                    fields: vec![
                        v1::ValueField {
                            field_id: Some(1),
                            name: String::new(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::StringValue(VISIBLE_CANARY.to_owned())),
                            }),
                        },
                        v1::ValueField {
                            field_id: Some(2),
                            name: String::new(),
                            value: Some(v1::Value {
                                kind: Some(v1::value::Kind::StringValue(MARKER.to_owned())),
                            }),
                        },
                    ],
                }),
            })),
        };
        for mode in [OutputMode::Json, OutputMode::Human] {
            let terminal = render_entity(&response);
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let _ = terminal.emit(mode, &mut stdout, &mut stderr);
            assert!(
                contains(&stdout, VISIBLE_CANARY.as_bytes()),
                "released values must reach the raw bytes"
            );
            assert!(
                contains(&stdout, MARKER.as_bytes()),
                "the redaction marker must survive rendering verbatim"
            );
        }
    }

    fn result_terminal(name: &str, result: &JsonValue) -> Terminal {
        let status = result["status"].as_str().expect("result status");
        if name.starts_with("contract.validate.") {
            use v1::compilation_diagnostics::Diagnostics;
            use v1::validate_contract_response::Result;
            let result = match status {
                "valid" => Result::Valid(v1::Unit {}),
                "invalid_syntax" => Result::Invalid(v1::CompilationDiagnostics {
                    diagnostics: Some(Diagnostics::Syntax(v1::SyntaxDiagnosticList {
                        diagnostics: result["diagnostics"]
                            .as_array()
                            .expect("syntax diagnostics")
                            .iter()
                            .map(|diagnostic| v1::SyntaxDiagnostic {
                                code: text(diagnostic, "code"),
                                summary: text(diagnostic, "summary"),
                                help: optional_text(diagnostic, "help"),
                                span: Some(span(&diagnostic["span"])),
                                expected: diagnostic["expected"]
                                    .as_array()
                                    .expect("expected tokens")
                                    .iter()
                                    .map(|value| value.as_str().expect("token").to_owned())
                                    .collect(),
                            })
                            .collect(),
                    })),
                }),
                "invalid_semantic" => Result::Invalid(v1::CompilationDiagnostics {
                    diagnostics: Some(Diagnostics::Semantic(v1::SemanticDiagnosticList {
                        diagnostics: result["diagnostics"]
                            .as_array()
                            .expect("semantic diagnostics")
                            .iter()
                            .map(|diagnostic| v1::SemanticDiagnostic {
                                code: text(diagnostic, "code"),
                                summary: text(diagnostic, "summary"),
                                help: optional_text(diagnostic, "help"),
                                primary_span: Some(span(&diagnostic["primary_span"])),
                                related_span: diagnostic.get("related_span").map(span),
                            })
                            .collect(),
                    })),
                }),
                _ => panic!("unexpected validation status {status}"),
            };
            return render_contract_validation(&v1::ValidateContractResponse {
                result: Some(result),
            });
        }
        if name.starts_with("contract.deploy.") {
            use v1::deploy_contract_response::Result;
            let result = match status {
                "activated" => Result::Activated(contract_descriptor(&result["contract"])),
                "already_active" => Result::AlreadyActive(contract_descriptor(&result["contract"])),
                "expected_version_mismatch" => {
                    Result::ExpectedActiveVersionMismatch(v1::ExpectedActiveVersionMismatch {
                        actual_active_version: optional_u64_string(result, "actual_active_version"),
                    })
                }
                "bundle_conflict" => Result::BundleConflict(v1::Unit {}),
                "invalid_syntax" => {
                    use v1::compilation_diagnostics::Diagnostics;
                    Result::InvalidSource(v1::CompilationDiagnostics {
                        diagnostics: Some(Diagnostics::Syntax(v1::SyntaxDiagnosticList {
                            diagnostics: result["diagnostics"]
                                .as_array()
                                .expect("syntax diagnostics")
                                .iter()
                                .map(|diagnostic| v1::SyntaxDiagnostic {
                                    code: text(diagnostic, "code"),
                                    summary: text(diagnostic, "summary"),
                                    help: optional_text(diagnostic, "help"),
                                    span: Some(span(&diagnostic["span"])),
                                    expected: diagnostic["expected"]
                                        .as_array()
                                        .expect("expected tokens")
                                        .iter()
                                        .map(|value| value.as_str().expect("token").to_owned())
                                        .collect(),
                                })
                                .collect(),
                        })),
                    })
                }
                "incompatible_candidate" => Result::IncompatibleCandidate(
                    contract_descriptor_with_compatibility(&result["contract"]),
                ),
                _ => panic!("unexpected deployment status {status}"),
            };
            return render_contract_deploy(&v1::DeployContractResponse {
                result: Some(result),
            });
        }
        if name.starts_with("command.execute.") {
            return render_execution(
                CommandIdentity::CommandExecute,
                &execution_from_json(result),
            );
        }
        if name.starts_with("command.outcome.") {
            let result = match status {
                "not_found" => v1::get_outcome_response::Result::NotFound(v1::Unit {}),
                "found" => {
                    v1::get_outcome_response::Result::Found(execution_from_json(&result["outcome"]))
                }
                _ => panic!("unexpected outcome status {status}"),
            };
            return render_outcome(&v1::GetOutcomeResponse {
                result: Some(result),
            });
        }
        if name.starts_with("entity.get.") {
            let result = match status {
                "not_found" => v1::get_entity_response::Result::NotFound(v1::Unit {}),
                "found" => v1::get_entity_response::Result::Found(v1::Entity {
                    entity_key: padded_bytes(result, "entity_key"),
                    entity_version: u64_string(result, "entity_version"),
                    written_by_contract_version: u64_string(result, "written_by_contract_version"),
                    fields: Some(record(&result["fields"])),
                }),
                _ => panic!("unexpected entity status {status}"),
            };
            return render_entity(&v1::GetEntityResponse {
                result: Some(result),
            });
        }
        if name.starts_with("commit.show.") {
            let result = match status {
                "not_found" => v1::get_commit_response::Result::NotFound(v1::Unit {}),
                "found" => v1::get_commit_response::Result::Found(commit(&result["commit"])),
                _ => panic!("unexpected commit status {status}"),
            };
            return render_commit(&v1::GetCommitResponse {
                result: Some(result),
                history_incarnation: 1,
            });
        }
        if name.starts_with("projection.query.") {
            return render_projection(&projection_response(result));
        }
        if name.starts_with("capability.bootstrap.") {
            use v1::bootstrap_create_capability_result::Result as BootstrapResult;
            let bearer_retained = result["bearer_retained"].as_bool().unwrap_or(false);
            let bootstrap_result = match status {
                "created" => BootstrapResult::Created(transition(&result["transition"])),
                "replayed" => BootstrapResult::Replayed(transition(&result["transition"])),
                "bootstrap_conflict" => BootstrapResult::BootstrapConflict(v1::Unit {}),
                _ => panic!("unexpected bootstrap status {status}"),
            };
            return render_bootstrap(
                &v1::CreateCapabilityResponse {
                    result: Some(v1::create_capability_response::Result::Bootstrap(
                        v1::BootstrapCreateCapabilityResult {
                            result: Some(bootstrap_result),
                        },
                    )),
                },
                bearer_retained,
            );
        }
        if name.starts_with("capability.create.") {
            let disposition = match status {
                "created" => NormalCreateDisposition::Created(transition(&result["transition"])),
                "already_created_token_unavailable" => {
                    NormalCreateDisposition::AlreadyCreated(identity(&result["identity"]))
                }
                "capability_id_conflict" => NormalCreateDisposition::Conflict,
                _ => panic!("unexpected capability-create status {status}"),
            };
            return render_normal_create(CommandIdentity::CapabilityCreate, &disposition);
        }
        if name.starts_with("capability.revoke.") {
            use v1::revoke_capability_response::Result;
            let result = match status {
                "revoked" => Result::Revoked(transition(&result["transition"])),
                "already_revoked" => Result::AlreadyRevoked(transition(&result["transition"])),
                "capability_not_found" => Result::CapabilityNotFound(v1::Unit {}),
                _ => panic!("unexpected revoke status {status}"),
            };
            return render_revoke(
                CommandIdentity::CapabilityRevoke,
                &v1::RevokeCapabilityResponse {
                    result: Some(result),
                },
            );
        }
        if name.starts_with("server.health.") {
            return render_health(&health_response(result));
        }
        if name.starts_with("backup.create.") {
            if status == "busy" {
                return render_create_maintenance_start(&v1::CreateOfflineBackupResponse {
                    disposition: v1::OfflineMaintenanceStartDisposition::Busy as i32,
                    operation: None,
                    busy: Some(maintenance_busy_from_json(result)),
                });
            }
            return render_create_maintenance_start(&v1::CreateOfflineBackupResponse {
                disposition: maintenance_disposition(status),
                operation: Some(maintenance_operation(result)),
                busy: None,
            });
        }
        if name.starts_with("backup.restore.") {
            return render_restore_maintenance_start(&v1::RestoreOfflineBackupResponse {
                disposition: maintenance_disposition(status),
                operation: Some(maintenance_operation(result)),
                busy: None,
            });
        }
        if name.starts_with("backup.retire.") {
            return render_retire_maintenance_start(&v1::RetireOfflineBackupResponse {
                disposition: maintenance_disposition(status),
                operation: Some(maintenance_operation(result)),
                busy: None,
            });
        }
        if name.starts_with("storage.scrub.") {
            return render_storage_scrub_maintenance_start(&v1::StartOfflineStorageScrubResponse {
                disposition: maintenance_disposition(status),
                operation: Some(maintenance_operation(result)),
                busy: None,
            });
        }
        if name.starts_with("backup.operation.") {
            let result = match status {
                "not_found" => {
                    v1::get_offline_maintenance_operation_response::Result::NotFound(v1::Unit {})
                }
                "found" => v1::get_offline_maintenance_operation_response::Result::Found(
                    maintenance_operation(result),
                ),
                _ => panic!("unexpected maintenance operation status {status}"),
            };
            return render_maintenance_operation(&v1::GetOfflineMaintenanceOperationResponse {
                result: Some(result),
            });
        }
        if name.starts_with("demo.budget.") {
            return success(
                CommandIdentity::DemoBudget,
                "passed",
                &DemoResultFixture {
                    status: "passed",
                    adapter: result["adapter"].as_str().expect("adapter"),
                    case: result["case"].as_str().expect("case"),
                    workload_version: result["workload_version"]
                        .as_u64()
                        .expect("workload version") as u32,
                },
            );
        }
        panic!("unregistered result fixture {name}");
    }

    #[derive(Serialize)]
    struct DemoResultFixture<'a> {
        status: &'a str,
        adapter: &'a str,
        case: &'a str,
        workload_version: u32,
    }

    struct OrderedJson<'a>(&'a JsonValue);

    impl Serialize for OrderedJson<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            match self.0 {
                JsonValue::Null => serializer.serialize_unit(),
                JsonValue::Bool(value) => serializer.serialize_bool(*value),
                JsonValue::Number(value) => {
                    if let Some(value) = value.as_u64() {
                        serializer.serialize_u64(value)
                    } else if let Some(value) = value.as_i64() {
                        serializer.serialize_i64(value)
                    } else if let Some(value) = value.as_f64() {
                        serializer.serialize_f64(value)
                    } else {
                        Err(S::Error::custom("invalid JSON number"))
                    }
                }
                JsonValue::String(value) => serializer.serialize_str(value),
                JsonValue::Array(values) => {
                    let mut sequence = serializer.serialize_seq(Some(values.len()))?;
                    for value in values {
                        sequence.serialize_element(&OrderedJson(value))?;
                    }
                    sequence.end()
                }
                JsonValue::Object(values) => {
                    let mut fields = values.iter().collect::<Vec<_>>();
                    fields.sort_by(|(left, _), (right, _)| {
                        error_key_order(left)
                            .cmp(&error_key_order(right))
                            .then_with(|| left.cmp(right))
                    });
                    let mut map = serializer.serialize_map(Some(fields.len()))?;
                    for (key, value) in fields {
                        map.serialize_entry(key, &OrderedJson(value))?;
                    }
                    map.end()
                }
            }
        }
    }

    fn error_key_order(key: &str) -> u8 {
        match key {
            "type" => 0,
            "code" => 1,
            "message" => 2,
            "recovery_action" => 3,
            "details" => 4,
            "incident_id" => 5,
            "capability_id" => 6,
            "case" => 7,
            "stream" => 8,
            "issues" => 9,
            "path" => 10,
            "field_id" => 11,
            "list_index" => 12,
            "active_contract_version" => 13,
            _ => 100,
        }
    }

    fn fixture(name: &str) -> (Vec<u8>, JsonValue) {
        let bytes = fs::read(fixture_root().join(name)).expect("fixture bytes");
        let document = serde_json::from_slice(&bytes).expect("fixture JSON");
        (bytes, document)
    }

    fn fixture_root() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/output-v1")
    }

    fn command_from_text(command: &str) -> CommandIdentity {
        match command {
            "contract.validate" => CommandIdentity::ContractValidate,
            "contract.explain" => CommandIdentity::ContractExplain,
            "contract.deploy" => CommandIdentity::ContractDeploy,
            "command.execute" => CommandIdentity::CommandExecute,
            "command.outcome" => CommandIdentity::CommandOutcome,
            "entity.get" => CommandIdentity::EntityGet,
            "commit.show" => CommandIdentity::CommitShow,
            "projection.query" => CommandIdentity::ProjectionQuery,
            "capability.bootstrap" => CommandIdentity::CapabilityBootstrap,
            "capability.create" => CommandIdentity::CapabilityCreate,
            "capability.revoke" => CommandIdentity::CapabilityRevoke,
            "server.health" => CommandIdentity::ServerHealth,
            "backup.create" => CommandIdentity::BackupCreate,
            "backup.restore" => CommandIdentity::BackupRestore,
            "backup.retire" => CommandIdentity::BackupRetire,
            "backup.operation" => CommandIdentity::BackupOperation,
            "storage.scrub" => CommandIdentity::StorageScrub,
            "storage.preflight" => CommandIdentity::StoragePreflight,
            "storage.compact" => CommandIdentity::StorageCompact,
            "demo.budget" => CommandIdentity::DemoBudget,
            _ => panic!("unknown command {command}"),
        }
    }

    fn error_exit(error: &JsonValue) -> u8 {
        let kind = error["type"].as_str().expect("error type");
        let code = error["code"].as_str().expect("error code");
        if kind == "uncertain" || code == "outcome_unknown" {
            3
        } else if kind == "public" || kind == "client" || kind == "domain" || code == "demo_failed"
        {
            1
        } else {
            2
        }
    }

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack
            .windows(needle.len())
            .any(|candidate| candidate == needle)
    }

    fn text(value: &JsonValue, key: &str) -> String {
        value[key].as_str().expect(key).to_owned()
    }

    fn optional_text(value: &JsonValue, key: &str) -> Option<String> {
        value
            .get(key)
            .and_then(JsonValue::as_str)
            .map(str::to_owned)
    }

    fn u32_number(value: &JsonValue, key: &str) -> u32 {
        u32::try_from(value[key].as_u64().expect(key)).expect("u32")
    }

    fn u64_string(value: &JsonValue, key: &str) -> u64 {
        value[key].as_str().expect(key).parse().expect("u64")
    }

    fn optional_u64_string(value: &JsonValue, key: &str) -> Option<u64> {
        value
            .get(key)
            .and_then(JsonValue::as_str)
            .map(|number| number.parse().expect("optional u64"))
    }

    fn padded_bytes(value: &JsonValue, key: &str) -> Vec<u8> {
        STANDARD
            .decode(value[key].as_str().expect(key))
            .expect("base64")
    }

    fn hex_bytes(value: &JsonValue, key: &str) -> Vec<u8> {
        decode_hex(value[key].as_str().expect(key))
    }

    fn decode_hex(value: &str) -> Vec<u8> {
        assert_eq!(value.len() % 2, 0);
        (0..value.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&value[index..index + 2], 16).expect("hex byte"))
            .collect()
    }

    fn uuid_bytes(value: &JsonValue, key: &str) -> Vec<u8> {
        parse_uuid(value[key].as_str().expect(key))
            .expect("UUID")
            .to_vec()
    }

    fn maintenance_disposition(value: &str) -> i32 {
        match value {
            "accepted" => v1::OfflineMaintenanceStartDisposition::Accepted as i32,
            "already_accepted" => v1::OfflineMaintenanceStartDisposition::AlreadyAccepted as i32,
            "terminal" => v1::OfflineMaintenanceStartDisposition::Terminal as i32,
            "busy" => v1::OfflineMaintenanceStartDisposition::Busy as i32,
            _ => panic!("unknown maintenance disposition {value}"),
        }
    }

    fn maintenance_busy_from_json(value: &JsonValue) -> v1::MaintenanceBusy {
        let holder = match value["holder"].as_str().expect("holder") {
            "online_backup" => v1::MaintenanceHolderKind::OnlineBackup as i32,
            "online_scrub" => v1::MaintenanceHolderKind::OnlineScrub as i32,
            "online_restore" => v1::MaintenanceHolderKind::OnlineRestore as i32,
            "offline_maintenance" => v1::MaintenanceHolderKind::OfflineMaintenance as i32,
            "contract_migration" => v1::MaintenanceHolderKind::ContractMigration as i32,
            "promotion" => v1::MaintenanceHolderKind::Promotion as i32,
            "demotion" => v1::MaintenanceHolderKind::Demotion as i32,
            "startup_or_recovery" => v1::MaintenanceHolderKind::StartupOrRecovery as i32,
            other => panic!("unknown maintenance holder {other}"),
        };
        let holder_operation_id = value
            .get("holder_operation_id")
            .and_then(JsonValue::as_str)
            .map(|text| parse_uuid(text).expect("holder UUID").to_vec())
            .unwrap_or_default();
        v1::MaintenanceBusy {
            holder,
            holder_operation_id,
        }
    }

    fn maintenance_operation(value: &JsonValue) -> v1::OfflineMaintenanceOperation {
        let kind = match value["kind"].as_str().expect("maintenance kind") {
            "create_backup" => v1::OfflineMaintenanceOperationKind::CreateBackup,
            "restore_backup" => v1::OfflineMaintenanceOperationKind::RestoreBackup,
            "retire_backup" => v1::OfflineMaintenanceOperationKind::RetireBackup,
            other => panic!("unknown maintenance kind {other}"),
        };
        let phase = match value["phase"].as_str().expect("maintenance phase") {
            "accepted" => v1::OfflineMaintenancePhase::Accepted,
            "draining" => v1::OfflineMaintenancePhase::Draining,
            "offline" => v1::OfflineMaintenancePhase::Offline,
            "artifact_published" => v1::OfflineMaintenancePhase::ArtifactPublished,
            "validating" => v1::OfflineMaintenancePhase::Validating,
            "succeeded" => v1::OfflineMaintenancePhase::Succeeded,
            "failed_closed" => v1::OfflineMaintenancePhase::FailedClosed,
            other => panic!("unknown maintenance phase {other}"),
        };
        let failure = match value.get("failure").and_then(JsonValue::as_str) {
            None => v1::OfflineMaintenanceFailureClass::Unspecified,
            Some("validation_failed") => v1::OfflineMaintenanceFailureClass::ValidationFailed,
            Some("artifact_unavailable") => v1::OfflineMaintenanceFailureClass::ArtifactUnavailable,
            Some(other) => panic!("unknown maintenance failure {other}"),
        };
        v1::OfflineMaintenanceOperation {
            operation_id: uuid_bytes(value, "maintenance_operation_id"),
            kind: kind as i32,
            backup_name: text(value, "backup_name"),
            input_hash: hex_bytes(value, "input_hash"),
            phase: phase as i32,
            failure: failure as i32,
            archive_restore: None,
            format_refusal: None,
        }
    }

    fn span(value: &JsonValue) -> v1::SourceSpan {
        v1::SourceSpan {
            start: u32_number(value, "start"),
            end: u32_number(value, "end"),
        }
    }

    fn contract_descriptor(value: &JsonValue) -> v1::ContractDescriptor {
        v1::ContractDescriptor {
            contract_lineage: text(value, "contract_lineage"),
            contract_version: u64_string(value, "contract_version"),
            bundle_hash: hex_bytes(value, "bundle_hash"),
            source_hash: hex_bytes(value, "source_hash"),
            plan_root_hash: hex_bytes(value, "plan_root_hash"),
            compatibility: None,
            serving_floor_version: optional_u64_string(value, "serving_floor_version"),
        }
    }

    fn contract_descriptor_with_compatibility(value: &JsonValue) -> v1::ContractDescriptor {
        let mut descriptor = contract_descriptor(value);
        let compatibility = &value["compatibility"];
        descriptor.compatibility = Some(v1::ContractCompatibilitySummary {
            parent_contract_version: optional_u64_string(compatibility, "parent_contract_version"),
            parent_bundle_hash: compatibility
                .get("parent_bundle_hash")
                .map(|_| hex_bytes(compatibility, "parent_bundle_hash")),
            overall: match compatibility["overall"]
                .as_str()
                .expect("compatibility class")
            {
                "compatible" => v1::ContractCompatibilityClass::Compatible as i32,
                "requires_explicit_version" => {
                    v1::ContractCompatibilityClass::RequiresExplicitVersion as i32
                }
                "incompatible" => v1::ContractCompatibilityClass::Incompatible as i32,
                value => panic!("unknown compatibility class {value}"),
            },
            code_counts: compatibility["code_counts"]
                .as_array()
                .expect("compatibility code counts")
                .iter()
                .map(|count| v1::ContractCompatibilityCodeCount {
                    code: text(count, "code"),
                    count: u32_number(count, "count"),
                })
                .collect(),
        });
        descriptor
    }

    fn value(value: &JsonValue) -> v1::Value {
        let kind = match value["type"].as_str().expect("value type") {
            "null" => v1::value::Kind::NullValue(v1::NullValue::NullValue as i32),
            "bool" => v1::value::Kind::BoolValue(value["value"].as_bool().expect("bool")),
            "i64" => v1::value::Kind::I64Value(
                value["value"].as_str().expect("i64").parse().expect("i64"),
            ),
            "u64" => v1::value::Kind::U64Value(
                value["value"].as_str().expect("u64").parse().expect("u64"),
            ),
            "decimal" => v1::value::Kind::DecimalValue(decimal(value)),
            "money" => v1::value::Kind::MoneyValue(v1::Money {
                currency: text(value, "currency"),
                amount: Some(decimal(&value["amount"])),
            }),
            "string" => v1::value::Kind::StringValue(text(value, "value")),
            "bytes" => v1::value::Kind::BytesValue(padded_bytes(value, "value")),
            "uuid" => v1::value::Kind::UuidValue(uuid_bytes(value, "value")),
            "date" => v1::value::Kind::DateValue(v1::Date {
                days_since_unix_epoch: i32::try_from(
                    value["days_since_unix_epoch"].as_i64().expect("date"),
                )
                .expect("i32 date"),
            }),
            "timestamp" => v1::value::Kind::TimestampValue(timestamp(value)),
            "enum" => v1::value::Kind::EnumValue(v1::EnumValue {
                type_id: u32_number(value, "type_id"),
                variant_id: u32_number(value, "variant_id"),
                name: optional_text(value, "name").unwrap_or_default(),
            }),
            "list" => v1::value::Kind::ListValue(v1::ValueList {
                values: value["values"]
                    .as_array()
                    .expect("list")
                    .iter()
                    .map(self::value)
                    .collect(),
            }),
            "record" => v1::value::Kind::RecordValue(record(value)),
            "vector" => v1::value::Kind::VectorValue(v1::VectorValue {
                components: value["components"]
                    .as_array()
                    .expect("vector components")
                    .iter()
                    .map(|component| component.as_f64().expect("finite component") as f32)
                    .collect(),
            }),
            unknown => panic!("unknown value type {unknown}"),
        };
        v1::Value { kind: Some(kind) }
    }

    fn decimal(value: &JsonValue) -> v1::Decimal {
        v1::Decimal {
            coefficient_twos_complement: padded_bytes(value, "coefficient_twos_complement"),
            scale: u32_number(value, "scale"),
            precision: value
                .get("precision")
                .filter(|precision| !precision.is_null())
                .map(|_| u32_number(value, "precision")),
        }
    }

    fn timestamp(value: &JsonValue) -> v1::Timestamp {
        v1::Timestamp {
            seconds: value["seconds"]
                .as_str()
                .expect("timestamp seconds")
                .parse()
                .expect("i64 seconds"),
            nanos: u32_number(value, "nanos"),
        }
    }

    fn record(value: &JsonValue) -> v1::ValueRecord {
        v1::ValueRecord {
            fields: value["fields"]
                .as_array()
                .expect("record fields")
                .iter()
                .map(|field| v1::ValueField {
                    field_id: Some(u32_number(field, "field_id")),
                    name: String::new(),
                    value: Some(self::value(&field["value"])),
                })
                .collect(),
        }
    }

    fn execution_from_json(value: &JsonValue) -> v1::ExecuteCommandResponse {
        let status = match value["status"].as_str().expect("execution status") {
            "committed" => v1::execute_command_response::CompletionStatus::Committed,
            "replayed" => v1::execute_command_response::CompletionStatus::Replayed,
            "executed_read_only" => {
                v1::execute_command_response::CompletionStatus::ExecutedReadOnly
            }
            unknown => panic!("unknown execution status {unknown}"),
        };
        v1::ExecuteCommandResponse {
            status: status as i32,
            commit_sequence: optional_u64_string(value, "commit_sequence").unwrap_or(0),
            contract_version: u64_string(value, "contract_version"),
            plan_hash: hex_bytes(value, "plan_hash"),
            outcome_type: text(value, "outcome_type"),
            outcome: Some(self::value(&value["outcome"])),
            provenance_uri: optional_text(value, "provenance_uri").unwrap_or_default(),
            durability_mode: optional_text(value, "durability_mode").unwrap_or_default(),
            outcome_uri: optional_text(value, "outcome_uri"),
            history_incarnation: 1,
        }
    }

    fn commit(value: &JsonValue) -> v1::Commit {
        let actor = &value["actor"];
        let tenant_scope = match actor["tenant_scope"]["type"]
            .as_str()
            .expect("tenant scope")
        {
            "global" => v1::tenant_scope::Scope::Global(v1::Unit {}),
            "tenant" => {
                v1::tenant_scope::Scope::TenantId(text(&actor["tenant_scope"], "tenant_id"))
            }
            unknown => panic!("unknown tenant scope {unknown}"),
        };
        let actor_kind = match actor["actor_kind"].as_str().expect("actor kind") {
            "human" => v1::ActorKind::Human,
            "agent" => v1::ActorKind::Agent,
            "service" => v1::ActorKind::Service,
            unknown => panic!("unknown actor kind {unknown}"),
        };
        let durability = match value["durability"].as_str().expect("durability") {
            "sync" => v1::CommandDurability::Synchronous,
            "group" => v1::CommandDurability::Group,
            unknown => panic!("unknown durability {unknown}"),
        };
        v1::Commit {
            commit_sequence: u64_string(value, "commit_sequence"),
            admission_request_id: uuid_bytes(value, "admission_request_id"),
            contract_lineage: text(value, "contract_lineage"),
            contract_version: u64_string(value, "contract_version"),
            command_id: u32_number(value, "command_id"),
            plan_hash: hex_bytes(value, "plan_hash"),
            canonical_input_hash: hex_bytes(value, "canonical_input_hash"),
            actor: Some(v1::AdmittedActor {
                principal_id: text(actor, "principal_id"),
                actor_kind: actor_kind as i32,
                tenant_scope: Some(v1::TenantScope {
                    scope: Some(tenant_scope),
                }),
                agent_session_id: actor
                    .get("agent_session_id")
                    .map(|_| uuid_bytes(actor, "agent_session_id")),
            }),
            logical_time: Some(timestamp(&value["logical_time"])),
            partition_hash: hex_bytes(value, "partition_hash"),
            conflict_hashes: value["conflict_hashes"]
                .as_array()
                .expect("conflict hashes")
                .iter()
                .map(|hash| decode_hex(hash.as_str().expect("hash")))
                .collect(),
            affected_entities: value["affected_entities"]
                .as_array()
                .expect("affected entities")
                .iter()
                .map(|entity| v1::AffectedEntity {
                    entity_key: padded_bytes(entity, "entity_key"),
                    entity_version: u64_string(entity, "entity_version"),
                })
                .collect(),
            events: value["events"]
                .as_array()
                .expect("events")
                .iter()
                .map(|event| v1::DurableEvent {
                    event_id: Some(v1::EventId {
                        commit_sequence: u64_string(&event["event_id"], "commit_sequence"),
                        event_ordinal: u32_number(&event["event_id"], "event_ordinal"),
                    }),
                    event_type_id: u32_number(event, "event_type_id"),
                    payload: Some(record(&event["payload"])),
                })
                .collect(),
            outcome: Some(v1::DeclaredOutcome {
                outcome_id: u32_number(&value["outcome"], "outcome_id"),
                outcome_name: text(&value["outcome"], "outcome_name"),
                value: Some(record(&value["outcome"]["value"])),
            }),
            provenance_uri: text(value, "provenance_uri"),
            durability: durability as i32,
        }
    }

    fn projection_response(value: &JsonValue) -> v1::QueryProjectionResponse {
        use v1::query_projection_response::Result;
        let result = match value["status"].as_str().expect("projection status") {
            "ready" => Result::Ready(v1::QueryProjectionReady {
                data: Some(v1::ProjectionPage {
                    items: value["rows"]
                        .as_array()
                        .expect("projection rows")
                        .iter()
                        .map(|row| v1::ProjectionRow {
                            group: row["group"]
                                .as_array()
                                .expect("projection group")
                                .iter()
                                .map(self::value)
                                .collect(),
                            values: Some(record(&row["values"])),
                        })
                        .collect(),
                    next_cursor: value
                        .get("next_cursor")
                        .map(|_| padded_bytes(value, "next_cursor")),
                    observed_fence: Some(projection_fence(&value["observed_fence"])),
                }),
                frontier: Some(frontier(&value["frontier"])),
            }),
            "wait_timed_out" => Result::WaitTimedOut(v1::QueryProjectionWaitTimedOut {
                required_sequence: u64_string(value, "required_sequence"),
                current: Some(frontier(&value["current"])),
            }),
            "degraded" => Result::Degraded(v1::QueryProjectionDegraded {
                current: Some(frontier(&value["current"])),
                reason: Some(projection_reason(&value["reason"])),
            }),
            "invalid" => Result::Invalid(v1::QueryProjectionInvalid {
                reason: projection_failure(value["reason"].as_str().expect("projection failure"))
                    as i32,
                retained_sequence: value
                    .get("retained_sequence")
                    .map(|_| u64_string(value, "retained_sequence")),
            }),
            unknown => panic!("unknown projection status {unknown}"),
        };
        v1::QueryProjectionResponse {
            result: Some(result),
        }
    }

    fn projection_fence(value: &JsonValue) -> v1::ProjectionPageFence {
        let identity = &value["identity"];
        v1::ProjectionPageFence {
            identity: Some(v1::ProjectionIdentity {
                contract_lineage: text(identity, "contract_lineage"),
                projection_id: u32_number(identity, "projection_id"),
                projection_plan_hash: hex_bytes(identity, "projection_plan_hash"),
            }),
            generation: u64_string(value, "generation"),
            frontier: Some(frontier(&value["frontier"])),
        }
    }

    fn frontier(value: &JsonValue) -> v1::FrontierPosition {
        let position = match value["type"].as_str().expect("frontier type") {
            "before_first" => v1::frontier_position::Position::BeforeFirst(v1::Unit {}),
            "applied_through" => {
                v1::frontier_position::Position::AppliedThrough(u64_string(value, "sequence"))
            }
            unknown => panic!("unknown frontier {unknown}"),
        };
        v1::FrontierPosition {
            position: Some(position),
        }
    }

    fn projection_reason(value: &JsonValue) -> v1::ProjectionUnavailableReason {
        let reason = match value["type"].as_str().expect("projection reason") {
            "building" => v1::projection_unavailable_reason::Reason::Building(v1::Unit {}),
            "rebuilding" => v1::projection_unavailable_reason::Reason::Rebuilding(v1::Unit {}),
            "failure" => v1::projection_unavailable_reason::Reason::Failure(projection_failure(
                value["code"].as_str().expect("failure code"),
            ) as i32),
            unknown => panic!("unknown projection reason {unknown}"),
        };
        v1::ProjectionUnavailableReason {
            reason: Some(reason),
        }
    }

    fn projection_failure(value: &str) -> v1::ProjectionFailureCode {
        match value {
            "arithmetic_overflow" => v1::ProjectionFailureCode::ArithmeticOverflow,
            "malformed_durable_event" => v1::ProjectionFailureCode::MalformedDurableEvent,
            "missing_commit" => v1::ProjectionFailureCode::MissingCommit,
            "plan_or_schema_unavailable" => v1::ProjectionFailureCode::PlanOrSchemaUnavailable,
            "projection_state_integrity" => v1::ProjectionFailureCode::ProjectionStateIntegrity,
            "hard_limit_exceeded" => v1::ProjectionFailureCode::HardLimitExceeded,
            "source_unavailable" => v1::ProjectionFailureCode::SourceUnavailable,
            unknown => panic!("unknown projection failure {unknown}"),
        }
    }

    fn identity(value: &JsonValue) -> v1::CapabilityIdentity {
        v1::CapabilityIdentity {
            capability_id: uuid_bytes(value, "capability_id"),
            revision: u64_string(value, "revision"),
        }
    }

    fn transition(value: &JsonValue) -> v1::CapabilityTransition {
        v1::CapabilityTransition {
            identity: Some(identity(&value["identity"])),
            administration_sequence: u64_string(value, "administration_sequence"),
        }
    }

    fn health_response(value: &JsonValue) -> v1::HealthResponse {
        let result = if value["status"] == "pre_bootstrap" {
            let lifecycle = match value["lifecycle"].as_str().expect("lifecycle") {
                "process_alive" => v1::PreBootstrapLifecycle::Unspecified,
                "initializing_validation" => v1::PreBootstrapLifecycle::InitializingValidation,
                "initializing_bootstrap" => v1::PreBootstrapLifecycle::InitializingBootstrap,
                unknown => panic!("unknown lifecycle {unknown}"),
            };
            v1::health_response::Result::PreBootstrap(v1::PreBootstrapHealth {
                lifecycle: lifecycle as i32,
                liveness: value["liveness"].as_bool().expect("liveness"),
                readiness: value["readiness"].as_bool().expect("readiness"),
            })
        } else {
            let status = match value["status"].as_str().expect("health status") {
                "ready" => v1::HealthStatus::Ready,
                "not_ready" => v1::HealthStatus::NotReady,
                "degraded" => v1::HealthStatus::Degraded,
                unknown => panic!("unknown health status {unknown}"),
            };
            v1::health_response::Result::Authenticated(v1::AuthenticatedHealth {
                database_lineage: None,
                status: status as i32,
                active_contract_version: optional_u64_string(value, "active_contract_version"),
                last_commit_sequence: optional_u64_string(value, "last_commit_sequence"),
                components: value["components"]
                    .as_array()
                    .expect("health components")
                    .iter()
                    .map(health_component)
                    .collect(),
                started_at: Some(timestamp(&value["started_at"])),
                build: Some(build(&value["build"])),
                history_incarnation: optional_u64_string(value, "history_incarnation").unwrap_or(1),
                storage_scrub: None,
                projection_source_findings: Vec::new(),
            })
        };
        v1::HealthResponse {
            result: Some(result),
            database_alias: value["database"].as_str().unwrap_or("default").to_owned(),
            authentication_audience: value["audience"]
                .as_str()
                .unwrap_or("riffdb-grpc-loopback")
                .to_owned(),
        }
    }

    fn health_component(value: &JsonValue) -> v1::HealthComponent {
        let component = match value["component"].as_str().expect("component") {
            "authoritative_storage" => v1::HealthComponentKind::AuthoritativeStorage,
            "catalog" => v1::HealthComponentKind::Catalog,
            "commit_coordinator" => v1::HealthComponentKind::CommitCoordinator,
            "projection" => v1::HealthComponentKind::Projection,
            "outbox" => v1::HealthComponentKind::Outbox,
            "vector_staleness" => v1::HealthComponentKind::VectorStaleness,
            "replication" => v1::HealthComponentKind::Replication,
            "promotion_receipt" => v1::HealthComponentKind::PromotionReceipt,
            "archive" => v1::HealthComponentKind::Archive,
            unknown => panic!("unknown health component {unknown}"),
        };
        let status = match value["status"].as_str().expect("component status") {
            "healthy" => v1::HealthComponentStatus::Healthy,
            "degraded" => v1::HealthComponentStatus::Degraded,
            "unavailable" => v1::HealthComponentStatus::Unavailable,
            unknown => panic!("unknown component status {unknown}"),
        };
        let promotion_receipt = value["promotion_receipt"].as_str().map(|finding| {
            let finding = match finding {
                "promotion_receipt_missing" => v1::PromotionReceiptFinding::PromotionReceiptMissing,
                "acknowledged" => v1::PromotionReceiptFinding::Acknowledged,
                unknown => panic!("unknown promotion receipt finding {unknown}"),
            };
            finding as i32
        });
        v1::HealthComponent {
            component: component as i32,
            status: status as i32,
            replication: None,
            promotion_receipt,
        }
    }

    fn build(value: &JsonValue) -> v1::BuildInfo {
        v1::BuildInfo {
            semantic_version: text(value, "semantic_version"),
            git_revision: text(value, "git_revision"),
            rust_version: text(value, "rust_version"),
            enabled_features: value["enabled_features"]
                .as_array()
                .expect("features")
                .iter()
                .map(|feature| feature.as_str().expect("feature").to_owned())
                .collect(),
            storage_format_version: u32_number(value, "storage_format_version"),
            contract_ir_version: u32_number(value, "contract_ir_version"),
            mcp_protocol_baseline: text(value, "mcp_protocol_baseline"),
        }
    }

    #[test]
    fn envelope_order_and_final_lf_are_exact() {
        let terminal = success(
            CommandIdentity::ContractValidate,
            "valid",
            &Status { status: "valid" },
        );
        assert_eq!(
            terminal.json_bytes().expect("JSON"),
            include_bytes!("../fixtures/output-v1/contract.validate.valid.jsonl")
        );
    }

    #[test]
    fn public_errors_use_only_checked_registry_fields() {
        let terminal = client_error(
            CommandIdentity::EntityGet,
            &ClientError::Public(PublicError::authorization_denied()),
        );
        assert_eq!(
            terminal.json_bytes().expect("JSON"),
            include_bytes!("../fixtures/output-v1/entity.get.public_error.jsonl")
        );
    }

    /// ADR-0405 decision 9: a promotion refused because a control plane owns
    /// it names the closed remedy and the command to run, in JSON and in
    /// human output.
    // req: CPC-028
    #[test]
    fn a_control_plane_promotion_refusal_names_its_remedy() {
        let terminal = client_error(
            CommandIdentity::FollowerPromote,
            &ClientError::Public(PublicError::authorization_denied_with_remedy(
                riffdb_client_rust::OperatorRemedyCode::UseControlPlanePromotion,
            )),
        );
        let json = String::from_utf8(terminal.json_bytes().expect("JSON").to_vec()).unwrap();
        assert!(json.contains("\"code\":\"authorization_denied\""), "{json}");
        assert!(
            json.contains("\"remedy\":\"use_control_plane_promotion\""),
            "{json}"
        );
        assert!(
            json.contains("\"fix\":\"riffdb cluster promote --target\""),
            "{json}"
        );
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let exit = terminal.emit(OutputMode::Human, &mut stdout, &mut stderr);
        assert_eq!(exit, ExitCode::from(1));
        let human = String::from_utf8(stderr).unwrap();
        assert!(
            human.contains("fix: riffdb cluster promote --target"),
            "{human}"
        );
    }

    // req: DX-003, DX-005, ID-005
    #[test]
    fn tls_client_errors_are_path_free_and_actionable() {
        use riffdb_client_rust::TlsClientFailure;

        let terminal = client_error(
            CommandIdentity::ServerHealth,
            &ClientError::Tls(TlsClientFailure::TrustRootUnavailable),
        );
        let json = terminal.json_bytes().expect("JSON");
        assert_eq!(
            json,
            concat!(
                "{\"schema\":\"riffdb.cli.output/v1\",",
                "\"command\":\"server.health\",\"ok\":false,",
                "\"error\":{\"type\":\"client\",",
                "\"code\":\"tls_connection_failed\",",
                "\"message\":\"the verified TLS channel could not connect\"}}\n"
            )
            .as_bytes()
        );
        assert!(
            !json
                .windows(b"trust".len())
                .any(|window| window == b"trust")
        );

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let exit = terminal.emit(OutputMode::Human, &mut stdout, &mut stderr);
        assert_eq!(exit, ExitCode::from(1));
        assert!(stdout.is_empty());
        assert_eq!(
            stderr,
            include_bytes!(
                "../../../fixtures/diagnostics/cli-output-v2/server.health.tls_unavailable.human.txt"
            )
        );
    }

    #[test]
    fn simple_terminal_response_branches_match_accepted_goldens() {
        let deploy = v1::DeployContractResponse {
            result: Some(
                v1::deploy_contract_response::Result::ExpectedActiveVersionMismatch(
                    v1::ExpectedActiveVersionMismatch {
                        actual_active_version: None,
                    },
                ),
            ),
        };
        assert_fixture(
            &render_contract_deploy(&deploy),
            include_bytes!(
                "../fixtures/output-v1/contract.deploy.expected_version_mismatch_absent.jsonl"
            ),
        );

        let outcome = v1::GetOutcomeResponse {
            result: Some(v1::get_outcome_response::Result::NotFound(v1::Unit {})),
        };
        assert_fixture(
            &render_outcome(&outcome),
            include_bytes!("../fixtures/output-v1/command.outcome.not_found.jsonl"),
        );

        let entity = v1::GetEntityResponse {
            result: Some(v1::get_entity_response::Result::NotFound(v1::Unit {})),
        };
        assert_fixture(
            &render_entity(&entity),
            include_bytes!("../fixtures/output-v1/entity.get.not_found.jsonl"),
        );

        let commit = v1::GetCommitResponse {
            result: Some(v1::get_commit_response::Result::NotFound(v1::Unit {})),
            history_incarnation: 1,
        };
        assert_fixture(
            &render_commit(&commit),
            include_bytes!("../fixtures/output-v1/commit.show.not_found.jsonl"),
        );

        let projection = v1::QueryProjectionResponse {
            result: Some(v1::query_projection_response::Result::Invalid(
                v1::QueryProjectionInvalid {
                    reason: v1::ProjectionFailureCode::ProjectionStateIntegrity as i32,
                    retained_sequence: None,
                },
            )),
        };
        assert_fixture(
            &render_projection(&projection),
            include_bytes!("../fixtures/output-v1/projection.query.invalid.jsonl"),
        );
    }

    #[test]
    fn capability_and_health_closed_branches_match_accepted_goldens() {
        let bootstrap = v1::CreateCapabilityResponse {
            result: Some(v1::create_capability_response::Result::Bootstrap(
                v1::BootstrapCreateCapabilityResult {
                    result: Some(
                        v1::bootstrap_create_capability_result::Result::BootstrapConflict(
                            v1::Unit {},
                        ),
                    ),
                },
            )),
        };
        assert_fixture(
            &render_bootstrap(&bootstrap, false),
            include_bytes!("../fixtures/output-v1/capability.bootstrap.bootstrap_conflict.jsonl"),
        );

        assert_fixture(
            &render_normal_create(
                CommandIdentity::CapabilityCreate,
                &NormalCreateDisposition::Conflict,
            ),
            include_bytes!("../fixtures/output-v1/capability.create.capability_id_conflict.jsonl"),
        );

        let revoke = v1::RevokeCapabilityResponse {
            result: Some(v1::revoke_capability_response::Result::CapabilityNotFound(
                v1::Unit {},
            )),
        };
        assert_fixture(
            &render_revoke(CommandIdentity::CapabilityRevoke, &revoke),
            include_bytes!("../fixtures/output-v1/capability.revoke.capability_not_found.jsonl"),
        );

        let health = v1::HealthResponse {
            result: Some(v1::health_response::Result::PreBootstrap(
                v1::PreBootstrapHealth {
                    lifecycle: v1::PreBootstrapLifecycle::InitializingBootstrap as i32,
                    liveness: true,
                    readiness: false,
                },
            )),
            database_alias: "default".to_owned(),
            authentication_audience: "riffdb-grpc-loopback".to_owned(),
        };
        assert_fixture(
            &render_health(&health),
            include_bytes!("../fixtures/output-v1/server.health.initializing_bootstrap.jsonl"),
        );

        let process_alive = v1::HealthResponse {
            result: Some(v1::health_response::Result::PreBootstrap(
                v1::PreBootstrapHealth {
                    lifecycle: v1::PreBootstrapLifecycle::Unspecified as i32,
                    liveness: true,
                    readiness: false,
                },
            )),
            database_alias: String::new(),
            authentication_audience: String::new(),
        };
        assert_fixture(
            &render_health(&process_alive),
            include_bytes!("../fixtures/output-v1/server.health.process_alive.jsonl"),
        );
    }

    #[test]
    fn json_and_human_staging_accept_exact_limit_and_reject_one_excess_byte() {
        let base = Terminal::new(
            CommandIdentity::ContractValidate,
            true,
            &String::new(),
            String::new(),
            false,
            0,
        );
        let base_len = base.json_bytes().expect("base JSON").len();
        let exact = Terminal::new(
            CommandIdentity::ContractValidate,
            true,
            &"x".repeat(MAX_OUTPUT_BYTES - base_len),
            String::new(),
            false,
            0,
        );
        assert_eq!(
            exact.json_bytes().expect("exact JSON").len(),
            MAX_OUTPUT_BYTES
        );
        let excessive = Terminal::new(
            CommandIdentity::ContractValidate,
            true,
            &"x".repeat(MAX_OUTPUT_BYTES - base_len + 1),
            String::new(),
            false,
            0,
        );
        assert_eq!(excessive.json, Err(RenderFailure::TooLarge));

        let exact = Terminal::new(
            CommandIdentity::ContractValidate,
            true,
            &Status { status: "valid" },
            "x".repeat(MAX_OUTPUT_BYTES - 1),
            false,
            0,
        );
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let _ = exact.emit(OutputMode::Human, &mut stdout, &mut stderr);
        assert_eq!(stdout.len(), MAX_OUTPUT_BYTES);
        assert!(stderr.is_empty());

        let excessive = Terminal::new(
            CommandIdentity::ContractValidate,
            true,
            &Status { status: "valid" },
            "x".repeat(MAX_OUTPUT_BYTES),
            false,
            0,
        );
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        let _ = excessive.emit(OutputMode::Human, &mut stdout, &mut stderr);
        assert!(stdout.is_empty());
        assert_eq!(stderr, OUTPUT_TOO_LARGE);
    }

    #[test]
    fn human_success_uses_the_checked_dto_and_escapes_control_text() {
        #[derive(Serialize)]
        struct HumanFixture<'a> {
            status: &'a str,
            commit_sequence: &'a str,
            outcome_type: &'a str,
            labels: Vec<&'a str>,
        }

        let terminal = success(
            CommandIdentity::CommandExecute,
            "committed",
            &HumanFixture {
                status: "committed",
                commit_sequence: "42",
                outcome_type: "Allocated\n\u{1b}",
                labels: vec!["first", "second"],
            },
        );
        let human = terminal.human.as_deref().expect("human");
        assert!(human.starts_with("command.execute: committed\n"));
        assert!(human.contains("  commit_sequence: 42\n"));
        assert!(human.contains("  outcome_type: Allocated\\n\\u{1b}\n"));
        assert!(human.contains("  labels: 2\n    [0]: first\n    [1]: second"));
        assert!(!human.contains('\u{1b}'));
    }

    #[test]
    fn human_empty_collections_match_the_accepted_bracket_golden() {
        #[derive(Serialize)]
        struct NestedFixture<'a> {
            empty: Vec<&'a str>,
        }

        #[derive(Serialize)]
        struct HumanFixture<'a> {
            status: &'a str,
            empty: Vec<&'a str>,
            groups: Vec<Vec<&'a str>>,
            nested: NestedFixture<'a>,
        }

        let terminal = success(
            CommandIdentity::ServerHealth,
            "ready",
            &HumanFixture {
                status: "ready",
                empty: Vec::new(),
                groups: vec![Vec::new()],
                nested: NestedFixture { empty: Vec::new() },
            },
        );

        assert_eq!(
            terminal.human.as_deref().expect("human"),
            concat!(
                "server.health: ready\n",
                "  empty: []\n",
                "  groups: 1\n",
                "    [0]: []\n",
                "  nested:\n",
                "    empty: []"
            )
        );
    }

    #[test]
    fn rendering_failure_never_writes_partial_stdout_in_either_mode() {
        for mode in [OutputMode::Json, OutputMode::Human] {
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            let _ =
                rendering_failure(CommandIdentity::EntityGet).emit(mode, &mut stdout, &mut stderr);
            assert!(stdout.is_empty());
            assert_eq!(
                stderr,
                b"entity.get: output_render_failed: output rendering failed\n"
            );
        }
    }

    fn assert_fixture(terminal: &Terminal, fixture: &[u8]) {
        assert_eq!(terminal.json_bytes().expect("JSON"), fixture);
    }
    // req: DX-003, DX-005, ID-005
    #[test]
    fn v2_diagnostics_limit_refuses_whole_output_without_partial_json() {
        use crate::config_diagnostics::{ConfigCause, ConfigSetting, ConfigSource};
        for mode in [OutputMode::Human, OutputMode::Json, OutputMode::JsonV2] {
            let mut terminal = local_error(
                CommandIdentity::ServerHealth,
                "configuration_invalid",
                "client configuration is invalid",
            );
            for _ in 0..33 {
                terminal = terminal.with_configuration_diagnostic(ConfigurationDiagnostic::new(
                    ConfigSetting::MaxAttempts,
                    ConfigSource::Flag,
                    ConfigCause::RetryBounds,
                ));
            }
            let mut stdout = Vec::new();
            let mut stderr = Vec::new();
            assert_eq!(
                terminal.emit(mode, &mut stdout, &mut stderr),
                ExitCode::from(2)
            );
            assert!(stdout.is_empty());
            assert_eq!(
                stderr,
                b"server.health: output_too_large: output exceeds the CLI limit\n"
            );
        }
    }
}
