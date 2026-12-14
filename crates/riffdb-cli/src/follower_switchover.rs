//! Coordinated lossless `riffdb follower switchover` workflow (`ADR-0353` Decision 3, `REP-011`).

use std::ffi::OsString;
use std::num::NonZeroU64;

use riffdb_client_rust::{
    CallMetadata, ClientError, PublicErrorKind, RiffDbClient, generate_request_id, v1,
};
use serde::Serialize;

use crate::cli::FollowerSelectionArgs;
use crate::config::{EffectiveConfig, Environment, resolve_secondary_with_server_name};
use crate::credential::{CredentialError, normal_credential};
use crate::output::{
    CommandIdentity, Terminal, client_error, follower_switchover_uncertain, local_error, success,
};

pub(crate) struct FollowerSwitchoverArgs {
    pub(crate) target_selection: FollowerSelectionArgs,
    pub(crate) registration_generation: NonZeroU64,
    pub(crate) primary: Option<String>,
    pub(crate) primary_config: Option<OsString>,
    pub(crate) primary_server_name: Option<String>,
    pub(crate) primary_credential_file: Option<OsString>,
    pub(crate) target: Option<String>,
    pub(crate) target_config: Option<OsString>,
    pub(crate) target_server_name: Option<String>,
    pub(crate) target_credential_file: Option<OsString>,
    pub(crate) reattach_hold_id: Option<String>,
    pub(crate) reattach_hold_budget_sequences: NonZeroU64,
    pub(crate) reattach_source_endpoint: Option<String>,
    pub(crate) reattach_source_server_name: Option<String>,
    pub(crate) reattach_trust_root_path: Option<String>,
    pub(crate) reattach_credential_path: Option<String>,
    pub(crate) skip_reattach: bool,
    pub(crate) operation_id: Option<String>,
    pub(crate) fence_operation_id: Option<String>,
}

#[derive(Serialize)]
struct SwitchoverSummary {
    status: &'static str,
    database_id: String,
    history_incarnation: String,
    previous_leadership_epoch: String,
    new_leadership_epoch: String,
    handoff_transaction_sequence: String,
    application_rpo: String,
    former_primary_attached: bool,
    reattach_hold_id: Option<String>,
    fence_operation_id: String,
    operation_id: String,
}

struct EmptyEnv;
impl Environment for EmptyEnv {
    fn value(&self, _name: &str) -> Option<OsString> {
        None
    }
}

pub(crate) async fn execute_switchover(
    args: FollowerSwitchoverArgs,
    base_config: &EffectiveConfig,
    environment: &dyn Environment,
) -> Terminal {
    let identity = CommandIdentity::FollowerSwitchover;

    let Some(database_id) = parse_uuid_v7(&args.target_selection.database_id) else {
        return invalid_input(identity);
    };
    let Some(target_hold_id) = parse_hex16_nonzero(&args.target_selection.hold_id) else {
        return invalid_input(identity);
    };
    let reattach_hold_bytes = match args.reattach_hold_id.as_deref() {
        Some(raw) => match parse_hex16_nonzero(raw) {
            Some(bytes) => bytes,
            None => return invalid_input(identity),
        },
        None => target_hold_id,
    };

    let operation_id = match args.operation_id {
        Some(raw) => match parse_uuid_v7(&raw) {
            Some(id) => id,
            None => return invalid_input(identity),
        },
        None => match generate_request_id().map_err(ClientError::IdentifierGeneration) {
            Ok(id) => id.into_bytes(),
            Err(err) => return client_error(identity, &err),
        },
    };
    let fence_operation_id = match args.fence_operation_id {
        Some(raw) => match parse_uuid_v7(&raw) {
            Some(id) => id,
            None => return invalid_input(identity),
        },
        None => match generate_request_id().map_err(ClientError::IdentifierGeneration) {
            Ok(id) => id.into_bytes(),
            Err(err) => return client_error(identity, &err),
        },
    };

    let primary_effective = match resolve_secondary_with_server_name(
        base_config,
        args.primary_config.as_deref(),
        args.primary.as_deref(),
        args.primary_server_name.as_deref(),
        args.primary_credential_file.as_deref(),
    ) {
        Ok(cfg) => cfg,
        Err(_) => return invalid_input(identity),
    };
    let primary_meta = match resolve_endpoint_metadata(
        identity,
        &primary_effective,
        args.primary_config.is_some() || args.primary_credential_file.is_some(),
        environment,
    ) {
        Ok(meta) => meta,
        Err(term) => return term,
    };

    let target_effective = if args.target.is_some()
        || args.target_config.is_some()
        || args.target_server_name.is_some()
        || args.target_credential_file.is_some()
    {
        let endpoint_fallback = args.target.as_deref().or_else(|| {
            args.target_config
                .is_none()
                .then_some(base_config.endpoint.as_str())
        });
        match resolve_secondary_with_server_name(
            base_config,
            args.target_config.as_deref(),
            endpoint_fallback,
            args.target_server_name.as_deref(),
            args.target_credential_file.as_deref(),
        ) {
            Ok(cfg) => cfg,
            Err(_) => return invalid_input(identity),
        }
    } else {
        base_config.clone()
    };
    let target_meta = match resolve_endpoint_metadata(
        identity,
        &target_effective,
        args.target_config.is_some() || args.target_credential_file.is_some(),
        environment,
    ) {
        Ok(meta) => meta,
        Err(term) => return term,
    };

    let target_proto = v1::ReplicationFollowerTarget {
        database_id: database_id.to_vec(),
        history_incarnation: args.target_selection.history_incarnation.get(),
        leadership_epoch: args.target_selection.leadership_epoch.get(),
        hold_id: target_hold_id.to_vec(),
    };

    // Phase 1: Drain in-flight commits on `--primary` and record `DemotedStandby(S_handoff)`.
    let req_id_1 = match next_request_id_bytes() {
        Ok(id) => id,
        Err(err) => return client_error(identity, &err),
    };
    let mut primary_client = match connect_endpoint(&primary_effective).await {
        Ok(c) => c,
        Err(err) => return client_error(identity, &err),
    };
    let phase1_req = v1::DemotePrimaryToFollowerRequest {
        request_id: req_id_1,
        fence_operation_id: fence_operation_id.to_vec(),
        target: Some(target_proto.clone()),
        registration_generation: args.registration_generation.get(),
        new_source_endpoint: String::new(),
        new_source_server_name: String::new(),
        new_follower_hold_id: Vec::new(),
        new_leadership_epoch: 0,
        handoff_promotion_receipt: Vec::new(),
        new_source_trust_root_path: String::new(),
        new_source_credential_path: String::new(),
    };
    eprintln!(
        "switchover fence_operation_id={} operation_id={}",
        format_uuid_v7(&fence_operation_id),
        format_uuid_v7(&operation_id),
    );
    let phase1_receipt = match primary_client
        .demote_primary_to_follower(phase1_req, &primary_meta)
        .await
    {
        Ok(resp) => match resp.result {
            Some(v1::demote_primary_to_follower_response::Result::Receipt(r)) => r,
            Some(v1::demote_primary_to_follower_response::Result::Refusal(code)) => {
                return local_error(
                    identity,
                    refusal_code_name(code),
                    "primary refused lossless demotion handoff",
                );
            }
            None => {
                return local_error(identity, "protocol_error", "empty demotion response");
            }
        },
        Err(err) if is_uncertain_error(&err) => {
            return switchover_uncertain("prepare_handoff", &fence_operation_id, &operation_id);
        }
        Err(err) => return client_error(identity, &err),
    };
    let handoff_seq = phase1_receipt
        .handoff_position
        .as_ref()
        .map_or(0, |p| p.transaction_sequence);

    // Phase 2: Lossless `PromoteFollower` on `--target` (`RPO = 0`, preserving `history_incarnation`).
    let req_id_2 = match next_request_id_bytes() {
        Ok(id) => id,
        Err(err) => return client_error(identity, &err),
    };
    let mut target_client = match connect_endpoint(&target_effective).await {
        Ok(c) => c,
        Err(err) if is_uncertain_error(&err) => {
            return switchover_uncertain("promote_follower", &fence_operation_id, &operation_id);
        }
        Err(err) => return client_error(identity, &err),
    };
    let promote_req = v1::PromoteFollowerRequest {
        request_id: req_id_2,
        operation_id: operation_id.to_vec(),
        fence_operation_id: fence_operation_id.to_vec(),
        target: Some(target_proto.clone()),
        registration_generation: args.registration_generation.get(),
        lossless_switchover: true,
        accept_cutover_loss_operation_id: Vec::new(),
    };
    let promoted = match target_client
        .promote_follower(promote_req, &target_meta)
        .await
    {
        Ok(resp) => match resp.receipt {
            Some(r) => r,
            None => {
                return local_error(identity, "protocol_error", "empty promotion receipt");
            }
        },
        Err(err) if is_uncertain_error(&err) => {
            return switchover_uncertain("promote_follower", &fence_operation_id, &operation_id);
        }
        Err(err) => return client_error(identity, &err),
    };

    let mut attached = false;
    let mut registered_hold_hex = None;
    if !args.skip_reattach {
        // Phase 3: Register the demoted node on the newly promoted primary at
        // the epoch its promotion receipt published.
        let req_id_3 = match next_request_id_bytes() {
            Ok(id) => id,
            Err(err) => return client_error(identity, &err),
        };
        let reattach_target = v1::ReplicationFollowerTarget {
            database_id: database_id.to_vec(),
            history_incarnation: promoted.history_incarnation,
            leadership_epoch: promoted.leadership_epoch,
            hold_id: reattach_hold_bytes.to_vec(),
        };
        let reg_req = v1::RegisterFollowerRequest {
            request_id: req_id_3,
            target: Some(reattach_target),
            hold_budget_sequences: args.reattach_hold_budget_sequences.get(),
            expires_at_application_sequence: None,
        };
        match target_client.register_follower(reg_req, &target_meta).await {
            Ok(resp) => match resp.result {
                Some(v1::register_follower_response::Result::Receipt(_)) => {}
                Some(v1::register_follower_response::Result::Refusal(_)) => {
                    return local_error(
                        identity,
                        "reattach_registration_refused",
                        "promoted primary refused follower registration for demoted node",
                    );
                }
                None => {
                    return local_error(identity, "protocol_error", "empty registration response");
                }
            },
            Err(err) if is_uncertain_error(&err) => {
                return switchover_uncertain(
                    "register_reattached_follower",
                    &fence_operation_id,
                    &operation_id,
                );
            }
            Err(err) => return client_error(identity, &err),
        }

        // Phase 4: Complete in-place follower attachment on `--primary` at `S_handoff + 1`.
        let source_endpoint = args
            .reattach_source_endpoint
            .unwrap_or_else(|| target_effective.endpoint.clone());
        let source_server_name = args
            .reattach_source_server_name
            .or(args.target_server_name)
            .or_else(|| {
                target_effective
                    .tls
                    .as_ref()
                    .map(|t| t.expected_server_identity().as_str().to_owned())
            })
            .or_else(|| host_from_uri(&source_endpoint))
            .unwrap_or_default();
        let req_id_4 = match next_request_id_bytes() {
            Ok(id) => id,
            Err(err) => return client_error(identity, &err),
        };
        let phase2_req = v1::DemotePrimaryToFollowerRequest {
            request_id: req_id_4,
            fence_operation_id: fence_operation_id.to_vec(),
            target: Some(target_proto),
            registration_generation: args.registration_generation.get(),
            new_source_endpoint: source_endpoint,
            new_source_server_name: source_server_name,
            new_follower_hold_id: reattach_hold_bytes.to_vec(),
            new_leadership_epoch: promoted.leadership_epoch,
            handoff_promotion_receipt: promoted.handoff_promotion_receipt,
            new_source_trust_root_path: args.reattach_trust_root_path.unwrap_or_default(),
            new_source_credential_path: args.reattach_credential_path.unwrap_or_default(),
        };
        match primary_client
            .demote_primary_to_follower(phase2_req, &primary_meta)
            .await
        {
            Ok(resp) => match resp.result {
                Some(v1::demote_primary_to_follower_response::Result::Receipt(r)) => {
                    attached = r.attached_as_follower;
                    registered_hold_hex = Some(encode_hex(&reattach_hold_bytes));
                }
                Some(v1::demote_primary_to_follower_response::Result::Refusal(code)) => {
                    return local_error(
                        identity,
                        refusal_code_name(code),
                        "former primary refused follower attachment",
                    );
                }
                None => {
                    return local_error(identity, "protocol_error", "empty attachment response");
                }
            },
            Err(err) if is_uncertain_error(&err) => {
                return switchover_uncertain(
                    "complete_attachment",
                    &fence_operation_id,
                    &operation_id,
                );
            }
            Err(err) => return client_error(identity, &err),
        }
    }

    let summary = SwitchoverSummary {
        status: "switched_over",
        database_id: format_uuid_v7(&database_id),
        history_incarnation: promoted.history_incarnation.to_string(),
        previous_leadership_epoch: args.target_selection.leadership_epoch.get().to_string(),
        new_leadership_epoch: promoted.leadership_epoch.to_string(),
        handoff_transaction_sequence: handoff_seq.to_string(),
        application_rpo: promoted.application_rpo.to_string(),
        former_primary_attached: attached,
        reattach_hold_id: registered_hold_hex,
        fence_operation_id: format_uuid_v7(&fence_operation_id),
        operation_id: format_uuid_v7(&operation_id),
    };
    success(identity, "switched_over", &summary)
}

async fn connect_endpoint(config: &EffectiveConfig) -> Result<RiffDbClient, ClientError> {
    if let Some(tls) = &config.tls {
        return RiffDbClient::connect_verified_tls(tls).await;
    }
    let endpoint = config
        .endpoint
        .parse()
        .map_err(|_| ClientError::ConnectionFailure)?;
    RiffDbClient::connect(endpoint).await
}

fn resolve_endpoint_metadata(
    identity: CommandIdentity,
    effective: &EffectiveConfig,
    has_explicit_override: bool,
    environment: &dyn Environment,
) -> Result<CallMetadata, Terminal> {
    let res = if has_explicit_override && effective.credential_file.is_some() {
        normal_credential(effective, &EmptyEnv)
    } else {
        normal_credential(effective, environment)
    };
    res.map(|c| c.metadata).map_err(|err| match err {
        CredentialError::Required => local_error(
            identity,
            "credential_required",
            "a capability credential is required",
        ),
        CredentialError::SourcesConflict => local_error(
            identity,
            "credential_sources_conflict",
            "multiple capability credential sources were supplied",
        ),
        CredentialError::Invalid
        | CredentialError::BootstrapGeneration
        | CredentialError::BootstrapInvalid
        | CredentialError::Retention => local_error(
            identity,
            "credential_invalid",
            "capability credential is invalid",
        ),
        CredentialError::File(_) => local_error(
            identity,
            "credential_file_unavailable",
            "capability credential file is unavailable or has insecure permissions",
        ),
    })
}

fn next_request_id_bytes() -> Result<Vec<u8>, ClientError> {
    generate_request_id()
        .map(|id| id.into_bytes().to_vec())
        .map_err(ClientError::IdentifierGeneration)
}

fn invalid_input(identity: CommandIdentity) -> Terminal {
    local_error(identity, "invalid_input", "command input is invalid")
}

fn is_uncertain_error(error: &ClientError) -> bool {
    matches!(
        error,
        ClientError::OutcomeUnknown(_)
            | ClientError::ConnectionFailure
            | ClientError::DetailsFree(
                riffdb_client_rust::DetailsFreeStatus::TransportUnavailable
                    | riffdb_client_rust::DetailsFreeStatus::DeadlineExceeded
                    | riffdb_client_rust::DetailsFreeStatus::Cancelled
                    | riffdb_client_rust::DetailsFreeStatus::EmergencyInternal
            )
    ) || matches!(
        error,
        ClientError::Public(public_err) if public_err.kind() == PublicErrorKind::OutcomeUnknown
    )
}

fn switchover_uncertain(
    stage: &'static str,
    fence_operation_id: &[u8; 16],
    operation_id: &[u8; 16],
) -> Terminal {
    follower_switchover_uncertain(stage, fence_operation_id, operation_id)
}

fn refusal_code_name(code: i32) -> &'static str {
    match v1::PrimaryFenceRefusal::try_from(code) {
        Ok(v1::PrimaryFenceRefusal::LineageMismatch) => "lineage_mismatch",
        Ok(v1::PrimaryFenceRefusal::RegistrationMissingOrStale) => "registration_missing_or_stale",
        Ok(v1::PrimaryFenceRefusal::FenceConflict) => "fence_conflict",
        _ => "demotion_refused",
    }
}

fn parse_uuid_v7(raw: &str) -> Option<[u8; 16]> {
    if raw.len() != 36 {
        return None;
    }
    for (idx, b) in raw.bytes().enumerate() {
        if matches!(idx, 8 | 13 | 18 | 23) {
            if b != b'-' {
                return None;
            }
        } else if !b.is_ascii_hexdigit() || b.is_ascii_uppercase() {
            return None;
        }
    }
    let compact: String = raw.chars().filter(|c| *c != '-').collect();
    let bytes = riffdb_types::parse_hex16(&compact).ok()?;
    if (bytes[6] >> 4) != 0x7 || (bytes[8] >> 6) != 0b10 {
        return None;
    }
    Some(bytes)
}

fn parse_hex16_nonzero(raw: &str) -> Option<[u8; 16]> {
    if raw.len() != 32
        || raw
            .bytes()
            .any(|b| !b.is_ascii_hexdigit() || b.is_ascii_uppercase())
    {
        return None;
    }
    let bytes = riffdb_types::parse_hex16(raw).ok()?;
    (!bytes.iter().all(|b| *b == 0)).then_some(bytes)
}

fn format_uuid_v7(bytes: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn host_from_uri(uri: &str) -> Option<String> {
    let rest = uri
        .strip_prefix("https://")
        .or_else(|| uri.strip_prefix("http://"))?;
    let authority = rest.split('/').next()?;
    let host = if let Some(bracketed) = authority.strip_prefix('[') {
        bracketed.split(']').next()?
    } else {
        authority.split(':').next()?
    };
    (!host.is_empty()).then(|| host.to_owned())
}
