//! CLI subcommands for compiled multi-step durable sagas (`riffdb saga start|get|await|cancel|resume|abandon`).

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, Write};
use std::process::ExitCode;
use std::time::Duration;

use clap::Subcommand;
use riffdb_client_rust::{ApplicationValue, AttemptBudget, ClientSagaInstanceView};
use serde::Serialize;

use crate::cli::OutputMode;
use crate::config::{EffectiveConfig, Environment};
use crate::config_diagnostics::{ConfigSetting, ConfigSource};
use crate::credential::{CredentialError, normal_credential};
use crate::input::{MAX_INPUT_BYTES, read_path_or_stdin, utf8};
use crate::output::{CommandIdentity, client_error, local_error, local_error_with, success};

/// Subcommands for `riffdb saga`.
#[derive(Debug, Subcommand)]
pub(crate) enum SagaAction {
    /// Start or idempotently replay a compiled saga instance.
    Start {
        /// Compiled saga symbolic name.
        #[arg(long = "name", visible_alias = "saga")]
        name: String,
        /// Optional explicit UUIDv7 saga identifier.
        #[arg(long = "saga-id")]
        saga_id: Option<String>,
        /// Inline JSON object of saga input fields.
        #[arg(long = "input")]
        input: Option<String>,
        /// Path to JSON file (or `-` for stdin) of saga input fields.
        #[arg(long = "input-file")]
        input_file: Option<OsString>,
        /// Optional bounded wait window in milliseconds (`<= 30000`).
        #[arg(long = "await-millis")]
        await_millis: Option<u64>,
    },
    /// Read the durable status and step ledger of a saga instance.
    Get {
        /// Target UUIDv7 saga identifier.
        #[arg(long = "saga-id")]
        saga_id: String,
    },
    /// Wait up to a bounded window (`<= 30000ms`) for a saga instance to complete or block.
    Await {
        /// Target UUIDv7 saga identifier.
        #[arg(long = "saga-id")]
        saga_id: String,
        /// Maximum bounded wait window in milliseconds (`<= 30000`).
        #[arg(long = "await-millis", default_value_t = 5_000)]
        await_millis: u64,
    },
    /// Request explicit cancellation and reverse LIFO compensation of a saga instance.
    Cancel {
        /// Target UUIDv7 saga identifier.
        #[arg(long = "saga-id")]
        saga_id: String,
    },
    /// Resume a blocked or failed saga instance with fresh capability authority.
    Resume {
        /// Target UUIDv7 saga identifier.
        #[arg(long = "saga-id")]
        saga_id: String,
    },
    /// Operator only: end a `CompensationFailed` saga as `AbortedUncompensated`,
    /// recording the reason and the steps left uncompensated. Requires an
    /// unscoped orchestrator of the saga's role; runs no command.
    Abandon {
        /// Target UUIDv7 saga identifier.
        #[arg(long = "saga-id")]
        saga_id: String,
        /// Why the uncompensated effects are accepted (1 to 1024 bytes).
        #[arg(long = "reason")]
        reason: String,
    },
}

#[derive(Serialize)]
struct SagaAbandonCliOutput {
    saga_id: String,
    status: &'static str,
    revision: u64,
    operator_principal_id: String,
    operator_capability_id: String,
    reason: String,
    abandoned_at_seconds: i64,
    uncompensated_steps: Vec<u32>,
}

fn uuid_text(bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    if hex.len() != 32 {
        return hex;
    }
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

#[allow(clippy::too_many_arguments)]
async fn run_abandon(
    client: &mut riffdb_client_rust::RiffDbClient,
    identity: CommandIdentity,
    saga_id: &str,
    reason: String,
    metadata: &riffdb_client_rust::CallMetadata,
    output_mode: OutputMode,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> ExitCode {
    let Ok(saga_uuid) = riffdb_client_rust::ApplicationUuid::from_text(saga_id.to_owned()) else {
        if output_mode == OutputMode::JsonV2 {
            return local_error(identity, "invalid_saga_id", "saga id is invalid").emit(
                output_mode,
                stdout,
                stderr,
            );
        }
        let _ = writeln!(stderr, "error: --saga-id must be a UUIDv7");
        return ExitCode::from(2);
    };
    let request_id = match riffdb_client_rust::generate_request_id()
        .map_err(riffdb_client_rust::ClientError::IdentifierGeneration)
    {
        Ok(id) => id.into_bytes(),
        Err(error) => {
            if output_mode == OutputMode::JsonV2 {
                return client_error(identity, &error).emit(output_mode, stdout, stderr);
            }
            let _ = writeln!(stderr, "error abandoning saga: {error}");
            return ExitCode::from(1);
        }
    };
    let request = riffdb_client_rust::v1::AbandonSagaRequest {
        request_id: request_id.to_vec(),
        saga_id: saga_uuid.as_bytes().to_vec(),
        reason,
    };
    let response = match client.abandon_saga(request, metadata).await {
        Ok(response) => response,
        Err(error) => {
            if output_mode == OutputMode::JsonV2 {
                return client_error(identity, &error).emit(output_mode, stdout, stderr);
            }
            let _ = writeln!(stderr, "error abandoning saga: {error}");
            return ExitCode::from(1);
        }
    };
    let Some(riffdb_client_rust::v1::abandon_saga_response::Result::Abandoned(saga)) =
        response.result
    else {
        if output_mode == OutputMode::JsonV2 {
            return local_error_with(identity,&serde_json::json!({"type":"local","code":"saga_not_found","message":"saga not found"}),"saga_not_found","saga not found",1).emit(output_mode,stdout,stderr);
        }
        let _ = writeln!(stderr, "error: saga not found");
        return ExitCode::from(1);
    };
    let doc = SagaAbandonCliOutput {
        saga_id: uuid_text(&saga.saga_id),
        status: "AbortedUncompensated",
        revision: saga.revision,
        operator_principal_id: saga.operator_principal_id,
        operator_capability_id: uuid_text(&saga.operator_capability_id),
        reason: saga.reason,
        abandoned_at_seconds: saga.abandoned_at.map_or(0, |at| at.seconds),
        uncompensated_steps: saga.uncompensated_steps,
    };
    match output_mode {
        OutputMode::JsonV2 => {
            return success(identity, "abandoned", &doc).emit(output_mode, stdout, stderr);
        }
        OutputMode::Json => {
            if let Ok(json_text) = serde_json::to_string(&doc) {
                let _ = writeln!(stdout, "{json_text}");
            }
        }
        OutputMode::Human => {
            let _ = writeln!(
                stdout,
                "saga_id={} status={} revision={} uncompensated_steps={:?}",
                doc.saga_id, doc.status, doc.revision, doc.uncompensated_steps
            );
        }
    }
    ExitCode::SUCCESS
}

#[derive(Serialize)]
struct SagaCliOutput {
    saga_id: String,
    saga_name: String,
    execution_role: String,
    status: &'static str,
    disposition: &'static str,
    revision: u64,
    fencing_token: u64,
    current_step_index: u16,
    cancel_requested: bool,
    retry_count: u8,
    step_count: u64,
    terminal_outcome_name: Option<String>,
    diagnostic_reason: Option<String>,
    step_ledger: serde_json::Value,
    terminal_outcome: serde_json::Value,
    contract_version: u64,
    plan_hash: String,
}

impl SagaCliOutput {
    fn from_view(view: ClientSagaInstanceView) -> Self {
        let step_ledger = serde_json::from_str(&view.step_ledger_json)
            .unwrap_or_else(|_| serde_json::Value::Array(Vec::new()));
        let terminal_outcome = serde_json::from_str(&view.terminal_outcome_json)
            .unwrap_or_else(|_| serde_json::json!({}));
        Self {
            saga_id: view.saga_id,
            saga_name: view.saga_name,
            execution_role: view.execution_role,
            status: view.status.as_str(),
            disposition: view.disposition.as_str(),
            revision: view.revision,
            fencing_token: view.fencing_token,
            current_step_index: view.current_step_index,
            cancel_requested: view.cancel_requested,
            retry_count: view.retry_count,
            step_count: view.step_count,
            terminal_outcome_name: view.terminal_outcome_name,
            diagnostic_reason: view.diagnostic_reason,
            step_ledger,
            terminal_outcome,
            contract_version: view.contract_version,
            plan_hash: view
                .plan_hash
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect(),
        }
    }
}

impl SagaAction {
    pub(crate) const fn identity(&self) -> CommandIdentity {
        match self {
            Self::Start { .. } => CommandIdentity::SagaStart,
            Self::Get { .. } => CommandIdentity::SagaGet,
            Self::Await { .. } => CommandIdentity::SagaAwait,
            Self::Cancel { .. } => CommandIdentity::SagaCancel,
            Self::Resume { .. } => CommandIdentity::SagaResume,
            Self::Abandon { .. } => CommandIdentity::SagaAbandon,
        }
    }
}

pub(crate) async fn run_resolved_saga(
    action: SagaAction,
    config: &EffectiveConfig,
    environment: &dyn Environment,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> ExitCode {
    let sources = config.sources;
    let output_mode = if sources[ConfigSetting::Output.index()] == ConfigSource::Default {
        OutputMode::Json
    } else {
        config.output
    };
    let identity = action.identity();
    let metadata = match normal_credential(config, environment) {
        Ok(credential) => credential.metadata,
        Err(CredentialError::Required) if output_mode != OutputMode::JsonV2 => {
            let _ = writeln!(
                stderr,
                "error: --credential-file is required for saga operations"
            );
            return ExitCode::from(2);
        }
        Err(error) => {
            return crate::app::credential_terminal(identity, error)
                .with_configuration_sources(sources)
                .emit(output_mode, stdout, stderr);
        }
    };
    let mut client = match crate::app::connect(config).await {
        Ok(client) => client,
        Err(error) if output_mode != OutputMode::JsonV2 => {
            let _ = writeln!(stderr, "error connecting to server: {error}");
            return ExitCode::from(1);
        }
        Err(error) => {
            return client_error(identity, &error)
                .with_configuration_sources(sources)
                .emit(output_mode, stdout, stderr);
        }
    };
    let Some(attempts) = AttemptBudget::new(config.max_attempts) else {
        return local_error(
            identity,
            "configuration_invalid",
            "client configuration is invalid",
        )
        .emit(output_mode, stdout, stderr);
    };
    let view_opt = match action {
        SagaAction::Start {
            name,
            saga_id,
            input,
            input_file,
            await_millis,
        } => {
            let raw_json = match (input, input_file) {
                (Some(inline), None) => inline,
                (None, Some(path)) => {
                    let mut stdin = io::stdin().lock();
                    match read_path_or_stdin(&path, &mut stdin, MAX_INPUT_BYTES).and_then(utf8) {
                        Ok(text) => text,
                        Err(_) => {
                            if output_mode == OutputMode::JsonV2 {
                                return local_error(
                                    identity,
                                    "invalid_saga_input",
                                    "saga input is invalid",
                                )
                                .emit(output_mode, stdout, stderr);
                            }
                            let _ = writeln!(stderr, "error reading saga input file");
                            return ExitCode::from(2);
                        }
                    }
                }
                (None, None) => "{}".to_owned(),
                (Some(_), Some(_)) => {
                    if output_mode == OutputMode::JsonV2 {
                        return local_error(
                            identity,
                            "invalid_saga_input",
                            "saga input is invalid",
                        )
                        .emit(output_mode, stdout, stderr);
                    }
                    let _ = writeln!(stderr, "error: specify either --input or --input-file");
                    return ExitCode::from(2);
                }
            };
            let input_map = match parse_json_input_map(&raw_json) {
                Ok(map) => map,
                Err(msg) => {
                    if output_mode == OutputMode::JsonV2 {
                        return local_error(identity, "invalid_saga_input", msg).emit(
                            output_mode,
                            stdout,
                            stderr,
                        );
                    }
                    let _ = writeln!(stderr, "error: {msg}");
                    return ExitCode::from(2);
                }
            };
            let window = await_millis.map(Duration::from_millis);
            match client
                .start_saga(
                    &name,
                    saga_id.as_deref(),
                    input_map,
                    window,
                    attempts,
                    &metadata,
                )
                .await
            {
                Ok(res) => Some(res.instance),
                Err(err) => {
                    if output_mode == OutputMode::JsonV2 {
                        return crate::app::application_client_error(identity, err)
                            .with_configuration_sources(sources)
                            .emit(output_mode, stdout, stderr);
                    }
                    let _ = writeln!(stderr, "error starting saga: {err}");
                    return ExitCode::from(1);
                }
            }
        }
        SagaAction::Get { saga_id } => match client.get_saga(&saga_id, attempts, &metadata).await {
            Ok(opt) => opt,
            Err(err) => {
                if output_mode == OutputMode::JsonV2 {
                    return crate::app::application_client_error(identity, err)
                        .with_configuration_sources(sources)
                        .emit(output_mode, stdout, stderr);
                }
                let _ = writeln!(stderr, "error getting saga: {err}");
                return ExitCode::from(1);
            }
        },
        SagaAction::Await {
            saga_id,
            await_millis,
        } => {
            match client
                .await_saga(
                    &saga_id,
                    Duration::from_millis(await_millis),
                    attempts,
                    &metadata,
                )
                .await
            {
                Ok(opt) => opt,
                Err(err) => {
                    if output_mode == OutputMode::JsonV2 {
                        return crate::app::application_client_error(identity, err)
                            .with_configuration_sources(sources)
                            .emit(output_mode, stdout, stderr);
                    }
                    let _ = writeln!(stderr, "error awaiting saga: {err}");
                    return ExitCode::from(1);
                }
            }
        }
        SagaAction::Cancel { saga_id } => {
            match client.cancel_saga(&saga_id, attempts, &metadata).await {
                Ok(opt) => opt,
                Err(err) => {
                    if output_mode == OutputMode::JsonV2 {
                        return crate::app::application_client_error(identity, err)
                            .with_configuration_sources(sources)
                            .emit(output_mode, stdout, stderr);
                    }
                    let _ = writeln!(stderr, "error cancelling saga: {err}");
                    return ExitCode::from(1);
                }
            }
        }
        SagaAction::Abandon { saga_id, reason } => {
            let _ = attempts;
            return run_abandon(
                &mut client,
                identity,
                &saga_id,
                reason,
                &metadata,
                output_mode,
                stdout,
                stderr,
            )
            .await;
        }
        SagaAction::Resume { saga_id } => {
            match client.resume_saga(&saga_id, attempts, &metadata).await {
                Ok(opt) => opt,
                Err(err) => {
                    if output_mode == OutputMode::JsonV2 {
                        return crate::app::application_client_error(identity, err)
                            .with_configuration_sources(sources)
                            .emit(output_mode, stdout, stderr);
                    }
                    let _ = writeln!(stderr, "error resuming saga: {err}");
                    return ExitCode::from(1);
                }
            }
        }
    };

    let Some(view) = view_opt else {
        if output_mode == OutputMode::JsonV2 {
            return local_error_with(identity,&serde_json::json!({"type":"local","code":"saga_not_found","message":"saga not found"}),"saga_not_found","saga not found",1).emit(output_mode,stdout,stderr);
        }
        let _ = writeln!(stderr, "error: saga not found");
        return ExitCode::from(1);
    };
    let doc = SagaCliOutput::from_view(view);
    match output_mode {
        OutputMode::JsonV2 => {
            return success(identity, "observed", &doc).emit(output_mode, stdout, stderr);
        }
        OutputMode::Json => {
            if let Ok(json_text) = serde_json::to_string(&doc) {
                let _ = writeln!(stdout, "{json_text}");
            }
        }
        OutputMode::Human => {
            let _ = writeln!(
                stdout,
                "saga_id={} saga_name={} status={} disposition={} revision={} steps={}",
                doc.saga_id,
                doc.saga_name,
                doc.status,
                doc.disposition,
                doc.revision,
                doc.step_count
            );
        }
    }
    ExitCode::SUCCESS
}

fn parse_json_input_map(
    raw_json: &str,
) -> Result<BTreeMap<String, ApplicationValue>, &'static str> {
    let parsed: serde_json::Value =
        serde_json::from_str(raw_json).map_err(|_| "invalid JSON input")?;
    let serde_json::Value::Object(obj) = parsed else {
        return Err("saga input must be a JSON object");
    };
    let mut out = BTreeMap::new();
    for (k, v) in obj {
        out.insert(k, json_to_application_value(v)?);
    }
    Ok(out)
}

fn json_to_application_value(value: serde_json::Value) -> Result<ApplicationValue, &'static str> {
    match value {
        serde_json::Value::Null => Ok(ApplicationValue::Null),
        serde_json::Value::Bool(b) => Ok(ApplicationValue::Bool(b)),
        serde_json::Value::Number(n) => {
            if let Some(u) = n.as_u64() {
                Ok(ApplicationValue::U64(u))
            } else if let Some(i) = n.as_i64() {
                Ok(ApplicationValue::I64(i))
            } else {
                Err("floating-point numbers are not valid RiffDB values")
            }
        }
        serde_json::Value::String(s) => Ok(ApplicationValue::String(s)),
        serde_json::Value::Array(items) => {
            let mut list = Vec::with_capacity(items.len());
            for item in items {
                list.push(json_to_application_value(item)?);
            }
            Ok(ApplicationValue::List(list))
        }
        serde_json::Value::Object(map) => {
            let mut rec = BTreeMap::new();
            for (k, v) in map {
                rec.insert(k, json_to_application_value(v)?);
            }
            Ok(ApplicationValue::Record(rec))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: WF-002, WF-005, WF-011, WF-012, WF-013, ID-001, ID-002, TXN-001
    #[test]
    fn cli_saga_parser_parses_start_get_await_cancel_and_resume_subcommands() {
        use clap::Parser;
        let start = crate::cli::Cli::try_parse_from([
            "riffdb",
            "saga",
            "start",
            "--name",
            "CheckoutOrder",
            "--input",
            "{\"idempotency_key\":\"k1\",\"order_id\":901}",
            "--await-millis",
            "5000",
        ])
        .expect("parse saga start");
        let crate::cli::TopLevel::Saga {
            action:
                SagaAction::Start {
                    name,
                    await_millis,
                    input,
                    ..
                },
        } = start.command
        else {
            panic!("expected SagaAction::Start");
        };
        assert_eq!(name, "CheckoutOrder");
        assert_eq!(await_millis, Some(5000));
        let parsed_map = parse_json_input_map(&input.unwrap()).expect("valid json input");
        assert_eq!(
            parsed_map.get("order_id"),
            Some(&ApplicationValue::U64(901))
        );

        let cancel = crate::cli::Cli::try_parse_from([
            "riffdb",
            "saga",
            "cancel",
            "--saga-id",
            "018f0000-0000-7000-8000-010203040506",
        ])
        .expect("parse saga cancel");
        let crate::cli::TopLevel::Saga {
            action: SagaAction::Cancel { saga_id },
        } = cancel.command
        else {
            panic!("expected SagaAction::Cancel");
        };
        assert_eq!(saga_id, "018f0000-0000-7000-8000-010203040506");
    }
}
