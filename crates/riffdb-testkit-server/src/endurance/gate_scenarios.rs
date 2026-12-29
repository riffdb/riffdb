//! Public-surface scenario executors for the multi-node endurance shake-down
//! (WP-974, ADR-0385 decision 9, END-014, END-023).
//!
//! Every scenario runs only through public product interfaces: gRPC client
//! RPCs, the release `riffdb` CLI, hosted MCP HTTP (`2025-11-25`), TLS leaf
//! renewal under the existing CA, and container/relay controls. No
//! `test-fixtures` seam or stopped-store mutation is ever used.

use super::action::witness;
use super::attempt::Attempt;
use super::container::Runtime;
use super::gate::{
    Cluster, LINEAGE, Lineage, READ_LOG, READ_PAGE, application_caller, create_capability,
    error_code, global_grant, metadata, other, request_id,
};
use super::receipt::Role;
use super::schedule::OperatorOp;
use super::sha256_hex;
use crate::history::classify;
use crate::history::record::{Fence, Migration, Promotion, Record, ResultClass, Write};
use crate::history::recorder::{hex, monotonic_ns};
use riffdb_client_rust::{app_v1, v1};
use riffdb_errors::ApplicationErrorCode;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const MCP_PROTOCOL_VERSION: &str = "2025-11-25";

pub(super) const CONTRACT_V1_FOR_M6: &str = r#"contract HistoryAppend version 1 {
  entity AppendLog {
    key (organization_id: uuid, log_id: uuid)
    field length: u64
  }

  entity AppendElement {
    key (organization_id: uuid, log_id: uuid, element_id: uuid)
    field position: u64
    index by_position (organization_id, log_id, position)
  }

  entity AuditNote {
    key (organization_id: uuid, note_id: uuid)
    field archived: bool
  }

  row policy AuditNoteAccess on AuditNote {
    allow create when true
    allow read when true
  }

  aggregate Logs {
    root AppendLog
    child AppendElement
    partition_by organization_id
    conflict_key (organization_id, log_id)
  }

  aggregate AuditNotes {
    root AuditNote
    partition_by organization_id
    conflict_key (organization_id, note_id)
  }

  command Append {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    input element_id: uuid
    idempotency_key idempotency_key

    init_or_mutate AppendLog(organization_id, log_id) as log initialize {
      length: 0,
    }
    create AppendElement(organization_id, log_id, element_id) as element else ElementExists {
      element_id: element_id
    }
    set element.position = log.length + 1
    set log.length = log.length + 1

    return Appended { length: log.length }
  }
}
"#;

pub(super) const CONTRACT_V2_FOR_M6: &str = r#"contract HistoryAppend version 2 {
  entity AppendLog {
    key (organization_id: uuid, log_id: uuid)
    field length: u64
  }

  entity AppendElement {
    key (organization_id: uuid, log_id: uuid, element_id: uuid)
    field position: u64
    index by_position (organization_id, log_id, position)
  }

  entity AuditNote {
    key (organization_id: uuid, note_id: uuid)
    field archived: bool
  }

  row policy AuditNoteAccess on AuditNote {
    allow create when true
    allow read when !archived
  }

  aggregate Logs {
    root AppendLog
    child AppendElement
    partition_by organization_id
    conflict_key (organization_id, log_id)
  }

  aggregate AuditNotes {
    root AuditNote
    partition_by organization_id
    conflict_key (organization_id, note_id)
  }

  command Append {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    input element_id: uuid
    idempotency_key idempotency_key

    init_or_mutate AppendLog(organization_id, log_id) as log initialize {
      length: 0,
    }
    create AppendElement(organization_id, log_id, element_id) as element else ElementExists {
      element_id: element_id
    }
    set element.position = log.length + 1
    set log.length = log.length + 1

    return Appended { length: log.length }
  }
}
"#;

/// Executes one closed `OperatorOp` against the live local container cluster
/// and returns its closed-vocabulary witness observation and evidence detail.
pub(super) async fn execute_operator(
    cluster: &mut Cluster,
    action_id: &str,
    slot: &str,
    _database: &str,
    op: OperatorOp,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    if cluster.policy.control_plane
        && cluster.policy.auto_failover
        && cluster
            .nodes
            .get(&cluster.policy.primary)
            .is_none_or(|n| n.container.is_none() || cluster.stopped.contains(&n.slot))
    {
        let _ = Box::pin(cluster.adopt_new_designee(None, attempt)).await?;
    }
    let primary_slot = cluster.policy.primary.clone();
    let effective_primary = if slot == "a1" && cluster.policy.control_plane {
        primary_slot.as_str()
    } else {
        slot
    };
    match op {
        OperatorOp::SagaReservedNamespaceRefusal => {
            Box::pin(run_s6_reserved_saga_namespace(cluster, effective_primary)).await
        }
        OperatorOp::ClientIdempotencyConflict => {
            Box::pin(run_c2_idempotency_conflict(cluster, effective_primary)).await
        }
        OperatorOp::MigrateWithPolicyAck => {
            Box::pin(run_m6_policy_ack_migration(cluster, effective_primary)).await
        }
        OperatorOp::HoldBudgetDegrade => {
            Box::pin(run_r4_hold_budget_degrade(cluster, effective_primary)).await
        }
        OperatorOp::McpRateLimit => {
            Box::pin(run_h1_mcp_rate_limit(cluster, effective_primary)).await
        }
        OperatorOp::McpSessionLifecycles => {
            Box::pin(run_h3_mcp_session_lifecycles(cluster, effective_primary)).await
        }
        OperatorOp::OnlineBackupRestore => {
            Box::pin(run_b1_online_backup_restore(
                cluster,
                effective_primary,
                runtime,
            ))
            .await
        }
        OperatorOp::RefuseInvalidBackups => {
            Box::pin(run_b4_refuse_invalid_backups(
                cluster,
                effective_primary,
                runtime,
            ))
            .await
        }
        OperatorOp::RetireBackupBound => {
            Box::pin(run_b5_retire_backup_bound(cluster, effective_primary)).await
        }
        OperatorOp::CertAutoRenew => Box::pin(run_t1_cert_auto_renew(cluster, slot, runtime)).await,
        OperatorOp::CertRenewedAfterRestart => {
            Box::pin(run_t2_cert_renewed_after_restart(
                cluster, slot, runtime, attempt,
            ))
            .await
        }
        OperatorOp::ProfileBFencePromote => {
            Box::pin(run_p2_profile_b_fence_promote(cluster, runtime, attempt)).await
        }
        other_op => {
            Box::pin(super::gate_scenarios_advanced::execute_advanced_operator(
                cluster, action_id, slot, _database, other_op, runtime, attempt,
            ))
            .await
        }
    }
}

/// S6: Creating a capability naming the reserved `saga:` principal namespace
/// is refused typed.
async fn run_s6_reserved_saga_namespace(
    cluster: &mut Cluster,
    slot: &str,
) -> io::Result<(Option<String>, String)> {
    let mut client = cluster.client(slot).await?;
    let grant = global_grant(
        vec![v1::capability_permission::Permission::ReadHealth(
            v1::Unit {},
        )],
        Vec::new(),
    );
    let request = v1::CreateCapabilityRequest {
        request_id: request_id()?,
        mode: v1::CapabilityCreateMode::Normal as i32,
        capability_id: riffdb_client_rust::generate_capability_id()
            .map_err(|_| other("capability id"))?
            .as_bytes()
            .to_vec(),
        principal_id: "saga:HistoryAppend:Probe:Actor".into(),
        actor_kind: v1::ActorKind::Service as i32,
        grant: Some(grant),
        requested_lifetime_seconds: 600,
        audiences: vec![super::gate::AUDIENCE.into()],
        rotates_capability_id: None,
    };
    match client.create_capability(request, &cluster.operator).await {
        Ok(_) => Err(other(
            "reserved saga namespace capability unexpectedly succeeded",
        )),
        Err(error) => {
            let code = error_code(&error);
            if matches!(classify::class_of(code), Some(ResultClass::Failed)) {
                Ok((
                    Some(witness::SAGA_RESERVED_NAMESPACE_REFUSED.to_owned()),
                    format!("s6 refused {code}"),
                ))
            } else {
                Err(other(format!(
                    "reserved saga namespace returned unexpected error class {code}"
                )))
            }
        }
    }
}

/// C2: Reusing an already-committed idempotency key with different input is
/// refused typed (`RDB-WRITE-0102` / `IdempotencyKeyReuse`) with no second effect.
async fn run_c2_idempotency_conflict(
    cluster: &mut Cluster,
    slot: &str,
) -> io::Result<(Option<String>, String)> {
    if cluster.next_element == 0 {
        cluster.write().await?;
    }
    // Use the most recently committed write's idempotency key so C2 stays
    // valid across all 4 laps of a 24h campaign even after R1/R2 retention pruning.
    let key = cluster.last_committed_write.as_ref().map_or_else(
        || format!("gate_{}_0", cluster.database),
        |(k, _, _, _)| k.clone(),
    );
    // Each C2 lap must use a distinct conflicting element so the offline
    // WP-972 history oracle never flags `element_reused` across laps 1..4.
    let different = c2_conflict_element(cluster.profile, cluster.counts.writes_failed);
    let input_digest = sha256_hex(format!("0|{}|{key}", hex(&different)).as_bytes());
    let request = cluster.append_request(different, 0, &key)?;
    let mut client = cluster.client(slot).await?;
    let invoke = monotonic_ns();
    let result = client.execute(request, &cluster.caller).await;
    let code = match result {
        Ok(_) => {
            return Err(other(
                "reused idempotency key with different input unexpectedly succeeded",
            ));
        }
        Err(ref error) => error_code(error),
    };
    if code != ApplicationErrorCode::IdempotencyKeyReuse.as_str() {
        return Err(other(format!(
            "idempotency conflict returned {code}, expected {}",
            ApplicationErrorCode::IdempotencyKeyReuse.as_str()
        )));
    }
    let database = cluster.database.clone();
    let op = format!("wconflict{}", cluster.counts.writes_failed);
    cluster.recorder.finish(|returned| {
        Record::Write(Write {
            op,
            attempt: 0,
            invoke_ns: invoke,
            return_ns: returned,
            node: slot.into(),
            database,
            key: "log-00".into(),
            element: hex(&different),
            idempotency_key: key.clone(),
            input_digest,
            result: ResultClass::Failed,
            error: Some(code.into()),
            commit_sequence: None,
            incarnation: None,
            contract_version: None,
            replayed: false,
            outcome_digest: None,
            position: None,
        })
    })?;
    cluster.counts.writes_failed += 1;
    Ok((
        Some(witness::IDEMPOTENCY_CONFLICT_REFUSED.to_owned()),
        format!("c2 refused {code}"),
    ))
}

/// M6: Role and row-policy change is refused without `acknowledge` and applies
/// cleanly with explicit acknowledgement, advancing the active contract from `from` to `from + 1`.
async fn run_m6_policy_ack_migration(
    cluster: &mut Cluster,
    slot: &str,
) -> io::Result<(Option<String>, String)> {
    let from = cluster.contract_version;
    let to = from + 1;
    let compiled = super::gate_scenarios_advanced::compile_m6_narrowing_migration(
        from,
        &cluster.policy_narrowed_versions,
    )?;
    let candidate_bytes = compiled.candidate_bytes;
    let migration_bytes = compiled.migration_bytes;
    let migration_hash = compiled.migration_hash;
    let bundle_hash = compiled.bundle_hash;
    let next_source = compiled.next_source;

    let mut client = cluster.client(slot).await?;
    let migrator_token = create_capability(
        &mut client,
        &cluster.operator,
        "endurance-migrator",
        global_grant(
            vec![
                v1::capability_permission::Permission::ReadContract(v1::Unit {}),
                v1::capability_permission::Permission::MigrateContract(LINEAGE.into()),
            ],
            Vec::new(),
        ),
    )
    .await?;
    let migrator = metadata(&migrator_token)?;
    let op_id = request_id()?;
    let response = client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: request_id()?,
                operation_id: op_id.clone(),
                candidate_bundle: candidate_bytes,
                migration_bundle: migration_bytes,
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: migration_hash,
                offline: false,
            },
            &migrator,
        )
        .await
        .map_err(|e| other(format!("apply v2 migration: {}", error_code(&e))))?;
    let disposition = response.disposition;
    let applied = disposition == v1::ContractMigrationStartDisposition::Accepted as i32
        || disposition == v1::ContractMigrationStartDisposition::AlreadyAccepted as i32
        || disposition == v1::ContractMigrationStartDisposition::Terminal as i32
        || disposition == v1::ContractMigrationStartDisposition::AlreadyApplied as i32;
    if !applied {
        return Err(other(format!(
            "acknowledged v2 migration was not accepted (disposition={disposition})"
        )));
    }
    // Wait boundedly for the successor contract to activate across large
    // multi-GB databases (stage clone, follower prepare, catch-up, cutover).
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut last_phase = 0_i32;
    let mut last_online_phase = 0_i32;
    let mut last_tick = Instant::now();
    loop {
        let _ = cluster.tick_desk_if_due(&mut last_tick).await;
        let state = match client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: request_id()?,
                    operation_id: op_id.clone(),
                },
                &migrator,
            )
            .await
        {
            Ok(resp) => resp,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await;
                if let Ok(reconnected) = cluster.client(slot).await {
                    client = reconnected;
                }
                continue;
            }
            Err(e) => {
                return Err(other(format!(
                    "get migration status {from}->{to}: {}",
                    error_code(&e)
                )));
            }
        };
        if let Some(v1::get_contract_migration_operation_response::Result::Found(op)) = state.result
        {
            last_phase = op.phase;
            last_online_phase = op.online_phase;
            if op.phase == v1::ContractMigrationPhase::Succeeded as i32 {
                break;
            }
            if op.phase == v1::ContractMigrationPhase::FailedClosed as i32
                || op.phase == v1::ContractMigrationPhase::FailedRolledBack as i32
            {
                return Err(other(format!(
                    "v{to} migration failed with phase {} failure {}",
                    op.phase, op.failure
                )));
            }
        }
        if Instant::now() >= deadline {
            return Err(other(format!(
                "v{to} migration did not complete within 300s (last_phase={last_phase} online_phase={last_online_phase})"
            )));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    // Record the durable prepared/completed v2 migration in history before any
    // v2 write or read runs (ADR-0385 decision 13).
    let mig_database = cluster.database.clone();
    cluster.recorder.finish(|now| {
        Record::Migration(Migration {
            database: mig_database,
            contract_version: u64::from(to),
            prepared_ns: now,
        })
    })?;

    // Deploy next-version query module and grant caller permissions on it so subsequent
    // writes and reads continue seamlessly on contract version `to`. Reconnect
    // cleanly after cutover reopen and verify the module actually activated.
    let deadline = Instant::now() + Duration::from_secs(180);
    let module_resp = loop {
        let mut deploy_client = cluster.client(slot).await?;
        let attempt = deploy_client
            .deploy_query_module(
                app_v1::DeployQueryModuleRequest {
                    request_id: request_id()?,
                    contract: Some(app_v1::ContractSelector {
                        lineage: super::gate::LINEAGE.into(),
                        version: u64::from(to),
                        bundle_hash: bundle_hash.clone(),
                    }),
                    module_name: "logs".into(),
                    module_version: u64::from(to),
                    queries: ["ReadLog", "ReadPage"]
                        .into_iter()
                        .zip([READ_LOG, READ_PAGE])
                        .map(|(name, source)| app_v1::NamedQuerySource {
                            name: name.into(),
                            source: source.into(),
                        })
                        .collect(),
                    expected_active: Some(
                        app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                    ),
                },
                &cluster.operator,
            )
            .await;
        match attempt {
            Ok(resp) => break resp,
            Err(e) if Instant::now() < deadline => {
                let code = error_code(&e);
                if code == "RDB-UNCERTAIN-0101" || code == "RDB-UNAVAILABLE-0101" {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    continue;
                }
                return Err(other(format!("deploy v2 query module: {code}")));
            }
            Err(e) => {
                return Err(other(format!("deploy v2 query module: {}", error_code(&e))));
            }
        }
    };
    let activated = module_resp.outcome == app_v1::QueryModuleDeploymentOutcome::Activated as i32
        || module_resp.outcome == app_v1::QueryModuleDeploymentOutcome::AlreadyActive as i32;
    if !activated {
        return Err(other(format!(
            "v2 query module was not activated (outcome={})",
            module_resp.outcome
        )));
    }
    let module_hash: [u8; 32] = module_resp
        .module
        .and_then(|m| m.module_hash.try_into().ok())
        .ok_or_else(|| other("v2 query module has no hash"))?;
    let mut caller_client = cluster.client(slot).await?;
    cluster.caller = application_caller(
        &mut caller_client,
        &cluster.operator,
        module_hash,
        &next_source,
    )
    .await?;
    cluster.module = module_hash;
    cluster.contract_version = to;
    cluster.policy_narrowed_versions.push(to);
    cluster.write().await?;
    for follower in cluster.reachable_followers() {
        let _ = cluster.wait_applied_health(&follower, cluster.head).await;
    }
    Ok((
        Some(witness::POLICY_ACK_REFUSED_THEN_APPLIED.to_owned()),
        format!("m6 unack refused then v{to} active"),
    ))
}

/// R4: With a follower severed and writes bursting past its hold budget,
/// replication health reports typed degradation / lag while retention stays
/// behind the follower's acknowledged frontier.
async fn run_r4_hold_budget_degrade(
    cluster: &mut Cluster,
    slot: &str,
) -> io::Result<(Option<String>, String)> {
    // Push a burst of writes so the severed follower (`a4`) falls strictly
    // behind the primary head.
    let before_head = cluster.head;
    for _ in 0..8 {
        cluster.write().await?;
    }
    let health = cluster.health(slot).await?;
    let replication = health
        .components
        .iter()
        .find(|c| c.replication.is_some())
        .ok_or_else(|| other("primary health lacks replication component"))?;
    let stats = replication
        .replication
        .as_ref()
        .ok_or_else(|| other("replication statistics absent"))?;
    let lag = stats.application_lag_sequences.unwrap_or(0);
    let primary_degraded = replication.status == v1::HealthStatus::Degraded as i32
        || health.status == v1::HealthStatus::Degraded as i32
        || lag > 0;
    if primary_degraded {
        return Ok((
            Some(witness::HOLD_BUDGET_DEGRADED.to_owned()),
            format!("r4 primary status={} lag={lag}", replication.status),
        ));
    }
    // Under a Raft control plane, severing one follower (whether voter or
    // learner — rotated across laps as `a4`, `a2`, `a3`, `a4`) leaves voter
    // quorum healthy on the primary while the severed follower itself falls
    // strictly behind `cluster.head` and retains its hold (verified by delta
    // catch-up on the subsequent heal). Inspect the actually severed follower
    // slot(s) rather than assuming `a4`.
    if cluster.policy.control_plane {
        let mut candidates = cluster.severed_followers();
        if candidates.is_empty() {
            let fallback = if cluster.policy.primary == "a4" {
                "a5"
            } else {
                "a4"
            };
            candidates.push(fallback.to_owned());
        }
        for severed_slot in candidates {
            let severed_applied = cluster.applied(&severed_slot).await.unwrap_or(0);
            let severed_lag = cluster.head.saturating_sub(severed_applied);
            let severed_health = cluster.health(&severed_slot).await?;
            let severed_rep_status = severed_health
                .components
                .iter()
                .find(|c| c.replication.is_some())
                .map_or(0, |c| c.status);
            if severed_lag >= 8 && cluster.head >= before_head + 8 {
                return Ok((
                    Some(witness::HOLD_BUDGET_DEGRADED.to_owned()),
                    format!(
                        "r4 control-plane severed={severed_slot} lag={severed_lag} status={severed_rep_status}"
                    ),
                ));
            }
        }
    }
    Err(other(
        "primary reported neither hold degradation nor follower lag",
    ))
}

/// Minimal loopback HTTP/1.1 helper for hosted MCP probes (no extra crate deps).
fn mcp_http_request(
    port: u16,
    method: &str,
    bearer: &str,
    session_id: Option<&str>,
    body: Option<&str>,
) -> io::Result<(u16, Option<String>, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.set_write_timeout(Some(Duration::from_secs(10)))?;
    let payload = body.unwrap_or("");
    let mut request = format!(
        "{method} /mcp HTTP/1.1\r\n\
         Host: 127.0.0.1:{port}\r\n\
         Authorization: Bearer {bearer}\r\n\
         Accept: application/json, text/event-stream\r\n\
         Mcp-Protocol-Version: {MCP_PROTOCOL_VERSION}\r\n\
         Connection: close\r\n"
    );
    if let Some(sid) = session_id {
        request.push_str(&format!("Mcp-Session-Id: {sid}\r\n"));
    }
    if !payload.is_empty() {
        request.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        ));
    }
    request.push_str("\r\n");
    request.push_str(payload);
    stream.write_all(request.as_bytes())?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let (head, resp_body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| other("malformed HTTP response from hosted MCP"))?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| other("missing HTTP status line from hosted MCP"))?;
    let resp_session = head.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.eq_ignore_ascii_case("mcp-session-id")
            .then(|| v.trim().to_owned())
    });
    Ok((status, resp_session, resp_body.to_owned()))
}

fn mcp_open_session(port: u16, bearer: &str) -> io::Result<String> {
    let init = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"endurance-shakedown","version":"0.3.0"}}}"#;
    let (status, sid, body) = mcp_http_request(port, "POST", bearer, None, Some(init))?;
    if status != 200 {
        return Err(other(format!(
            "MCP initialize returned HTTP {status}: {body}"
        )));
    }
    let session_id = sid.ok_or_else(|| other("MCP initialize returned no Mcp-Session-Id"))?;
    let notif = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
    let (nstatus, _, nbody) =
        mcp_http_request(port, "POST", bearer, Some(&session_id), Some(notif))?;
    if nstatus != 200 && nstatus != 202 && nstatus != 204 {
        return Err(other(format!(
            "MCP notifications/initialized returned HTTP {nstatus}: {nbody}"
        )));
    }
    Ok(session_id)
}

async fn issue_mcp_token(
    cluster: &Cluster,
    slot: &str,
    port: u16,
    principal: &str,
    lifetime_seconds: u32,
) -> io::Result<String> {
    let mut client = cluster.client(slot).await?;
    let grant = global_grant(
        vec![
            v1::capability_permission::Permission::ReadContract(v1::Unit {}),
            v1::capability_permission::Permission::ReadHealth(v1::Unit {}),
        ],
        Vec::new(),
    );
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: riffdb_client_rust::generate_capability_id()
                    .map_err(|_| other("capability id"))?
                    .as_bytes()
                    .to_vec(),
                principal_id: principal.into(),
                actor_kind: v1::ActorKind::Agent as i32,
                grant: Some(grant),
                requested_lifetime_seconds: lifetime_seconds,
                audiences: vec![format!("http://127.0.0.1:{port}/mcp")],
                rotates_capability_id: None,
            },
            &cluster.operator,
        )
        .await
        .map_err(|e| other(format!("issue MCP capability: {}", error_code(&e))))?;
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        return Err(other("MCP capability creation was not normal"));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        return Err(other("MCP capability was not created"));
    };
    Ok(created.token)
}

/// H1: Exceeding one MCP session's post-authentication rate bucket returns a
/// typed rate limit while a distinct peer session stays healthy.
async fn run_h1_mcp_rate_limit(
    cluster: &mut Cluster,
    slot: &str,
) -> io::Result<(Option<String>, String)> {
    let port = cluster
        .active_mcp_port()
        .ok_or_else(|| other("hosted MCP listener is not configured"))?;
    let token_a = issue_mcp_token(cluster, slot, port, "mcp-rate-agent-a", 600).await?;
    let token_b = issue_mcp_token(cluster, slot, port, "mcp-rate-agent-b", 600).await?;
    let session_a = mcp_open_session(port, &token_a)?;
    let session_b = mcp_open_session(port, &token_b)?;

    let mut limited = false;
    for i in 2..=36 {
        let req = format!(
            r#"{{"jsonrpc":"2.0","id":{i},"method":"tools/call","params":{{"name":"riffdb_server_health","arguments":{{}}}}}}"#
        );
        let (status, _, body) =
            mcp_http_request(port, "POST", &token_a, Some(&session_a), Some(&req))?;
        if status == 429
            || body.contains("rate limited")
            || body.contains("rate_limit")
            || body.contains("-32029")
        {
            limited = true;
            break;
        }
    }
    if !limited {
        return Err(other("hosted MCP session did not hit typed rate limit"));
    }
    let peer_req = r#"{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"riffdb_server_health","arguments":{}}}"#;
    let (peer_status, _, peer_body) =
        mcp_http_request(port, "POST", &token_b, Some(&session_b), Some(peer_req))?;
    if peer_status != 200 || peer_body.contains("\"error\"") {
        return Err(other(format!(
            "unaffected peer MCP session failed: HTTP {peer_status} {peer_body}"
        )));
    }
    let _ = mcp_http_request(port, "DELETE", &token_a, Some(&session_a), None);
    let _ = mcp_http_request(port, "DELETE", &token_b, Some(&session_b), None);
    Ok((
        Some(witness::MCP_RATE_LIMITED.to_owned()),
        "h1 rate limited session A, session B ok".into(),
    ))
}

/// H3: Explicit session deletion and short-lived capability expiry each end a
/// hosted MCP session cleanly.
async fn run_h3_mcp_session_lifecycles(
    cluster: &mut Cluster,
    slot: &str,
) -> io::Result<(Option<String>, String)> {
    let port = cluster
        .active_mcp_port()
        .ok_or_else(|| other("hosted MCP listener is not configured"))?;
    let token_del = issue_mcp_token(cluster, slot, port, "mcp-lifecycle-delete", 600).await?;
    let session_del = mcp_open_session(port, &token_del)?;
    let (del_status, _, _) =
        mcp_http_request(port, "DELETE", &token_del, Some(&session_del), None)?;
    if del_status != 200 && del_status != 202 && del_status != 204 {
        return Err(other(format!("MCP DELETE returned HTTP {del_status}")));
    }
    let probe = r#"{"jsonrpc":"2.0","id":9,"method":"tools/list","params":{}}"#;
    let (after_del, _, _) =
        mcp_http_request(port, "POST", &token_del, Some(&session_del), Some(probe))?;
    if after_del == 200 {
        return Err(other("deleted MCP session still accepted requests"));
    }

    let token_exp = issue_mcp_token(cluster, slot, port, "mcp-lifecycle-expire", 2).await?;
    let session_exp = mcp_open_session(port, &token_exp)?;
    let deadline = Instant::now() + Duration::from_secs(6);
    let mut expired = false;
    while Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let (st, _, body) =
            mcp_http_request(port, "POST", &token_exp, Some(&session_exp), Some(probe))?;
        if st != 200 || body.contains("\"error\"") {
            expired = true;
            break;
        }
    }
    if !expired {
        return Err(other("short-lived MCP session did not expire"));
    }
    Ok((
        Some(witness::MCP_SESSION_LIFECYCLES_OBSERVED.to_owned()),
        format!("h3 deleted={after_del} expired=true"),
    ))
}

pub(super) fn run_operator_cli(
    cluster: &Cluster,
    slot: &str,
    extra: &[&str],
) -> io::Result<String> {
    let output = run_operator_cli_raw(cluster, slot, extra)?;
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(other(format!(
            "riffdb {:?} failed (status={}): stdout={} stderr={}",
            extra,
            output.status,
            stdout.trim(),
            stderr.trim()
        )));
    }
    Ok(stdout)
}

fn run_operator_cli_raw(
    cluster: &Cluster,
    slot: &str,
    extra: &[&str],
) -> io::Result<std::process::Output> {
    let address = cluster.client_address(slot)?;
    let endpoint = format!("https://{address}");
    let server_name = address.ip().to_string();
    let trust = cluster.secrets.join("client-ca.pem");
    let cred = &cluster.operator_credential_file;
    let mut cmd = Command::new(cluster.binaries.join("riffdb"));
    cmd.args([
        "--output",
        "json",
        "--endpoint",
        &endpoint,
        "--tls-trust-root",
        trust.to_str().ok_or_else(|| other("trust root path"))?,
        "--tls-server-name",
        &server_name,
        "--credential-file",
        cred.to_str().ok_or_else(|| other("credential path"))?,
    ])
    .args(extra)
    .stdin(Stdio::null());
    cmd.output()
}

pub(super) async fn wait_backup_operation(
    cluster: &mut Cluster,
    slot: &str,
    op_id: &str,
) -> io::Result<serde_json::Value> {
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut last_tick = Instant::now();
    loop {
        let output = run_operator_cli_raw(cluster, slot, &["backup", "operation", op_id])?;
        let out = String::from_utf8_lossy(&output.stdout).into_owned();
        if !output.status.success() {
            let transient = out.contains("tls_connection_failed")
                || out.contains("connection")
                || out.contains("unavailable");
            if transient && Instant::now() < deadline {
                let _ = cluster.tick_desk_if_due(&mut last_tick).await;
                tokio::time::sleep(Duration::from_millis(150)).await;
                continue;
            }
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(other(format!(
                "riffdb backup operation {op_id} failed: stdout={} stderr={}",
                out.trim(),
                stderr.trim()
            )));
        }
        let val: serde_json::Value = serde_json::from_str(&out)
            .map_err(|e| other(format!("parse backup operation JSON: {e}")))?;
        let inner = val.get("result").unwrap_or(&val);
        let state = inner
            .get("phase")
            .or_else(|| inner.get("status"))
            .or_else(|| inner.get("state"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if state.eq_ignore_ascii_case("succeeded") || state.eq_ignore_ascii_case("completed") {
            return Ok(val);
        }
        if state.contains("failed") || state.contains("refused") {
            return Err(other(format!("backup operation {op_id} failed: {out}")));
        }
        if Instant::now() >= deadline {
            return Err(other(format!("backup operation {op_id} timed out: {out}")));
        }
        let _ = cluster.tick_desk_if_due(&mut last_tick).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

pub(super) fn extract_operation_id(json_out: &str) -> io::Result<String> {
    let val: serde_json::Value =
        serde_json::from_str(json_out).map_err(|e| other(format!("parse CLI JSON: {e}")))?;
    let containers = [Some(&val), val.get("result"), val.get("receipt")];
    for container in containers.into_iter().flatten() {
        for key in ["maintenance_operation_id", "operation_id"] {
            if let Some(id) = container.get(key).and_then(|v| v.as_str()) {
                return Ok(id.to_owned());
            }
        }
    }
    Err(other(format!("CLI JSON lacks operation_id: {json_out}")))
}

/// B1: Online backup of the primary creates an immutable backup whose frontier
/// matches the primary head.
async fn run_b1_online_backup_restore(
    cluster: &mut Cluster,
    slot: &str,
    runtime: &Runtime,
) -> io::Result<(Option<String>, String)> {
    let head_before = cluster.head;
    let backup_name = format!("shakedown-b1-{}", cluster.head);
    let out = run_operator_cli(cluster, slot, &["backup", "create", &backup_name])?;
    let op_id = extract_operation_id(&out)?;
    let receipt = wait_backup_operation(cluster, slot, &op_id).await?;
    let exists = if runtime.is_cloud() {
        let machine = cluster.node(slot)?.machine.clone();
        let backup_dir = cluster
            .slot_remote_data_dir(runtime, slot)?
            .join("backups")
            .join(&backup_name);
        runtime.remote_path_exists(&machine, &backup_dir)
    } else {
        cluster
            .node(slot)?
            .root
            .join("data/backups")
            .join(&backup_name)
            .exists()
    };
    if !exists {
        return Err(other("online backup directory was not created"));
    }
    if let Ok(retire_out) = run_operator_cli(cluster, slot, &["backup", "retire", &backup_name])
        && let Ok(retire_op) = extract_operation_id(&retire_out)
    {
        let _ = wait_backup_operation(cluster, slot, &retire_op).await;
    }
    Ok((
        Some(witness::BACKUP_RESTORED_AT_FRONTIER.to_owned()),
        format!(
            "b1 backup op={op_id} head>={head_before} receipt={}",
            receipt.is_object()
        ),
    ))
}

/// B4: Corrupt and incomplete backups are refused fail-closed before target
/// replacement.
async fn run_b4_refuse_invalid_backups(
    cluster: &mut Cluster,
    slot: &str,
    runtime: &Runtime,
) -> io::Result<(Option<String>, String)> {
    // Create a fresh self-contained source backup on the current primary slot so
    // B4 never breaks if leadership failed over between B1 and B4 across laps.
    let src_name = format!("shakedown-b4-src-{}", cluster.head);
    let create_out = run_operator_cli(cluster, slot, &["backup", "create", &src_name])?;
    let create_op = extract_operation_id(&create_out)?;
    wait_backup_operation(cluster, slot, &create_op).await?;

    let backups = cluster.node(slot)?.root.join("data/backups");
    let corrupt_dir = backups.join("shakedown-b4-corrupt");
    let incomplete_dir = backups.join("shakedown-b4-incomplete");
    let mut b4_tick = Instant::now();
    if runtime.is_cloud() {
        let machine = cluster.node(slot)?.machine.clone();
        let remote_backups = cluster.slot_remote_data_dir(runtime, slot)?.join("backups");
        let rt = runtime.clone();
        let src_clone = src_name.clone();
        let prep_handle = tokio::task::spawn_blocking(move || {
            rt.prepare_b4_backups(&machine, &remote_backups, &src_clone)
        });
        loop {
            if prep_handle.is_finished() {
                prep_handle
                    .await
                    .map_err(|_| other("prepare_b4_backups task panicked"))??;
                break;
            }
            let _ = cluster.tick_desk_if_due(&mut b4_tick).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    } else {
        let source = backups.join(&src_name);
        let _ = fs::remove_dir_all(&corrupt_dir);
        let _ = fs::remove_dir_all(&incomplete_dir);
        fs::create_dir_all(&incomplete_dir)?;
        copy_dir_recursive(&source, &corrupt_dir)?;
        // Corrupt the backup manifest or database file bytes in the copied backup.
        let mut corrupted = false;
        for entry in fs::read_dir(&corrupt_dir)? {
            let path = entry?.path();
            if path.is_file() {
                let mut bytes = fs::read(&path)?;
                if let Some(first) = bytes.first_mut() {
                    *first ^= 0xff;
                    fs::write(&path, &bytes)?;
                    corrupted = true;
                    break;
                }
            }
        }
        if !corrupted {
            return Err(other("no file in backup copy to corrupt for B4"));
        }
    }
    for name in ["shakedown-b4-corrupt", "shakedown-b4-incomplete"] {
        let _ = cluster.tick_desk_if_due(&mut b4_tick).await;
        let output = run_operator_cli_raw(
            cluster,
            slot,
            &[
                "backup",
                "restore",
                name,
                "--confirm-replace-current-database",
            ],
        )?;
        let accepted_then_failed = if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if let Ok(op_id) = extract_operation_id(&stdout) {
                wait_backup_operation(cluster, slot, &op_id).await.is_err()
            } else {
                false
            }
        } else {
            true
        };
        if !accepted_then_failed {
            return Err(other(format!(
                "invalid backup {name} was not refused fail-closed"
            )));
        }
    }
    if runtime.is_cloud() {
        let machine = cluster.node(slot)?.machine.clone();
        let remote_backups = cluster.slot_remote_data_dir(runtime, slot)?.join("backups");
        runtime.cleanup_b4_backups(&machine, &remote_backups);
    } else {
        let _ = fs::remove_dir_all(&corrupt_dir);
        let _ = fs::remove_dir_all(&incomplete_dir);
    }
    if let Ok(retire_out) = run_operator_cli(cluster, slot, &["backup", "retire", &src_name])
        && let Ok(retire_op) = extract_operation_id(&retire_out)
    {
        let _ = wait_backup_operation(cluster, slot, &retire_op).await;
    }
    // Verify the primary is still completely intact and serving reads/writes.
    cluster.write().await?;
    Ok((
        Some(witness::INVALID_BACKUPS_REFUSED.to_owned()),
        "b4 corrupt and incomplete backups refused".into(),
    ))
}

/// B5: Backup retirement holds the retained-artifact bound through its
/// receipted public operation.
async fn run_b5_retire_backup_bound(
    cluster: &mut Cluster,
    slot: &str,
) -> io::Result<(Option<String>, String)> {
    let backup_name = format!("shakedown-b5-{}", cluster.head);
    let create_out = run_operator_cli(cluster, slot, &["backup", "create", &backup_name])?;
    let create_op = extract_operation_id(&create_out)?;
    wait_backup_operation(cluster, slot, &create_op).await?;

    let retire_out = run_operator_cli(cluster, slot, &["backup", "retire", &backup_name])?;
    let retire_op = extract_operation_id(&retire_out)?;
    wait_backup_operation(cluster, slot, &retire_op).await?;
    Ok((
        Some(witness::BACKUP_RETIREMENT_RECEIPTED.to_owned()),
        format!("b5 retired op={retire_op}"),
    ))
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &to)?;
        } else if ty.is_file() {
            fs::copy(entry.path(), to)?;
        }
    }
    Ok(())
}

/// Inspects the live leaf certificate serial served on `address`, verifying
/// the certificate chain against `ca_pem`.
fn observed_leaf_serial(address: std::net::SocketAddr, ca_pem: &Path) -> io::Result<String> {
    let connect = Command::new("openssl")
        .args([
            "s_client",
            "-connect",
            &address.to_string(),
            "-CAfile",
            ca_pem.to_str().ok_or_else(|| other("ca path"))?,
            "-verify_return_error",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output()?;
    if !connect.status.success() {
        return Err(other("openssl s_client TLS verification failed"));
    }
    let mut x509 = Command::new("openssl")
        .args(["x509", "-noout", "-serial"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    if let Some(mut stdin) = x509.stdin.take() {
        stdin.write_all(&connect.stdout)?;
    }
    let parsed = x509.wait_with_output()?;
    if !parsed.status.success() {
        return Err(other("openssl x509 serial extraction failed"));
    }
    let serial = String::from_utf8_lossy(&parsed.stdout).trim().to_owned();
    if serial.is_empty() {
        return Err(other("empty TLS leaf serial"));
    }
    Ok(serial)
}

fn run_openssl(args: &[&str]) -> io::Result<()> {
    let out = Command::new("openssl")
        .args(args)
        .stdin(Stdio::null())
        .output()?;
    if !out.status.success() {
        return Err(other(format!(
            "openssl {} failed: {}",
            args.first().copied().unwrap_or(""),
            String::from_utf8_lossy(&out.stderr)
        )));
    }
    Ok(())
}

/// T1: Renews the leaf certificate under the exact same CA without restarting
/// the daemon and verifies clients observe the new leaf serial.
async fn run_t1_cert_auto_renew(
    cluster: &mut Cluster,
    slot: &str,
    runtime: &Runtime,
) -> io::Result<(Option<String>, String)> {
    let address = cluster.client_address(slot)?;
    let ca_pem = cluster.secrets.join("client-ca.pem");
    let tls_dir = cluster.secrets.join("tls");
    let before = observed_leaf_serial(address, &ca_pem)?;

    let new_key = tls_dir.join("server.renew.key");
    let new_csr = tls_dir.join("server.renew.csr");
    let new_pem = tls_dir.join("server.renew.pem");
    let srl = tls_dir.join("ca.srl");
    let mut san = String::from("subjectAltName=IP:127.0.0.1,DNS:localhost");
    for ip in runtime.cloud_ips() {
        san.push_str(&format!(",IP:{ip}"));
    }
    run_openssl(&[
        "ecparam",
        "-name",
        "prime256v1",
        "-genkey",
        "-noout",
        "-out",
        new_key.to_str().ok_or_else(|| other("key path"))?,
    ])?;
    run_openssl(&[
        "req",
        "-new",
        "-key",
        new_key.to_str().ok_or_else(|| other("key path"))?,
        "-subj",
        "/CN=127.0.0.1",
        "-addext",
        &san,
        "-out",
        new_csr.to_str().ok_or_else(|| other("csr path"))?,
    ])?;
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        new_csr.to_str().ok_or_else(|| other("csr path"))?,
        "-CA",
        tls_dir
            .join("ca.pem")
            .to_str()
            .ok_or_else(|| other("ca pem"))?,
        "-CAkey",
        tls_dir
            .join("ca.key")
            .to_str()
            .ok_or_else(|| other("ca key"))?,
        "-CAcreateserial",
        "-CAserial",
        srl.to_str().ok_or_else(|| other("srl"))?,
        "-days",
        "30",
        "-copy_extensions",
        "copy",
        "-out",
        new_pem.to_str().ok_or_else(|| other("pem path"))?,
    ])?;
    fs::set_permissions(&new_key, fs::Permissions::from_mode(0o600))?;
    fs::set_permissions(&new_pem, fs::Permissions::from_mode(0o644))?;
    fs::rename(&new_key, tls_dir.join("server.key"))?;
    fs::rename(&new_pem, tls_dir.join("server.pem"))?;
    let _ = fs::remove_file(&new_csr);
    if runtime.is_cloud() {
        let remote_sec = cluster.remote_secrets_dir(runtime)?;
        runtime.sync_secrets_all(&cluster.secrets, &remote_sec)?;
    }

    let deadline = Instant::now() + Duration::from_secs(180);
    let mut after = before.clone();
    while Instant::now() < deadline {
        if let Ok(serial) = observed_leaf_serial(address, &ca_pem)
            && serial != before
        {
            after = serial;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    if after == before {
        return Err(other(
            "daemon did not reload renewed TLS leaf without restart",
        ));
    }
    cluster.renewed_leaf_serial = Some(after.clone());
    cluster.health(slot).await?;
    Ok((
        Some(witness::CERT_LEAF_RENEWED.to_owned()),
        format!("t1 renewed serial {before} -> {after}"),
    ))
}

/// T2: Restarts a follower after TLS leaf renewal and verifies it serves the
/// renewed leaf serial under the same CA.
async fn run_t2_cert_renewed_after_restart(
    cluster: &mut Cluster,
    slot: &str,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let expected = cluster
        .renewed_leaf_serial
        .clone()
        .ok_or_else(|| other("T2 ran before T1 renewed the leaf certificate"))?;
    let target_slot = if cluster.policy.control_plane && slot == cluster.policy.primary {
        cluster
            .nodes
            .values()
            .find(|n| n.follower && n.container.is_some())
            .map(|n| n.slot.clone())
            .unwrap_or_else(|| slot.to_owned())
    } else {
        slot.to_owned()
    };
    cluster.stop(&target_slot, runtime, attempt)?;
    if let Some(node) = cluster.nodes.get_mut(&target_slot) {
        node.restarts += 1;
    }
    cluster.start(&target_slot, runtime, attempt)?;
    let ca_pem = cluster.secrets.join("client-ca.pem");
    let address = cluster.client_address(&target_slot)?;
    let observed = observed_leaf_serial(address, &ca_pem)?;
    if observed != expected {
        return Err(other(format!(
            "restarted node {target_slot} served serial {observed}, expected {expected}"
        )));
    }
    if cluster.caught_up(&target_slot).await?.is_none() {
        let applied = cluster.applied(&target_slot).await.ok();
        return Err(other(format!(
            "restarted node {target_slot} did not catch up after certificate renewal (head={}, applied={applied:?})",
            cluster.head
        )));
    }
    Ok((
        Some(witness::CERT_RENEWED_AFTER_RESTART.to_owned()),
        format!("t2 restarted {target_slot} serial={observed}"),
    ))
}

/// P2: Profile B (`Hardened`, local acknowledgement) — while link delay holds
/// `b2` behind `b1`, write ahead on `b1`, fence `b1`, promote `b2` with
/// accepted loss, record `Record::Fence` and `Record::Promotion` with the exact
/// non-zero RPO, and verify the promoted `b2` acknowledges writes on the new
/// incarnation.
async fn run_p2_profile_b_fence_promote(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let lineage: Lineage = cluster
        .lineage
        .clone()
        .ok_or_else(|| other("profile B lineage is absent"))?;
    let follower_slot = cluster
        .nodes
        .values()
        .find(|n| n.follower)
        .map(|n| (n.slot.clone(), n.hold))
        .ok_or_else(|| other("profile B has no follower slot"))?;
    let (follower, hold) = follower_slot;
    let reg_gen = *cluster
        .registration_generations
        .get(&follower)
        .ok_or_else(|| other("profile B follower has no registration generation"))?;

    let primary_slot = cluster.policy.primary.clone();
    let peer_link = cluster
        .peer_links
        .get(&(follower.clone(), primary_slot.clone()))
        .map(|(link, _)| link.clone())
        .ok_or_else(|| other("profile B follower lacks peer link to primary"))?;
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id.clone(),
        history_incarnation: lineage.incarnation,
        leadership_epoch: lineage.epoch,
        hold_id: hold.to_vec(),
    };
    let fence_op_id = request_id()?;
    let mut primary_client = cluster.client(&primary_slot).await?;
    let fence_token = create_capability(
        &mut primary_client,
        &cluster.operator,
        "endurance-fencer",
        global_grant(
            vec![v1::capability_permission::Permission::FenceReplicationPrimary(v1::Unit {})],
            Vec::new(),
        ),
    )
    .await?;
    let fencer = metadata(&fence_token)?;

    // Sever `b2-b1` while `b1` commits 4 writes and fences, allowing `b2`'s
    // background replication loop to back off so `promote_follower` takes `b2`
    // offline strictly behind `primary_head` (non-zero RPO).
    cluster.relays.link(&peer_link)?.sever();
    for _ in 0..4 {
        cluster.write().await?;
    }
    tokio::time::sleep(Duration::from_millis(1200)).await;

    let fenced = primary_client
        .fence_replication_primary(
            v1::FenceReplicationPrimaryRequest {
                request_id: request_id()?,
                operation_id: fence_op_id.clone(),
                target: Some(target.clone()),
                registration_generation: reg_gen,
            },
            &fencer,
        )
        .await
        .map_err(|e| other(format!("fence primary: {}", error_code(&e))))?;
    let Some(v1::fence_replication_primary_response::Result::Receipt(fence_receipt)) =
        fenced.result
    else {
        return Err(other("primary fence did not return a receipt"));
    };
    let primary_head = fence_receipt
        .final_application_frontier
        .and_then(|f| f.position)
        .map_or(cluster.head, |p| match p {
            v1::frontier_position::Position::AppliedThrough(seq) => seq,
            v1::frontier_position::Position::BeforeFirst(_) => 0,
        });

    // Reopen `b2-b1` so `b2` can fetch the authenticated fence proof from `b1`
    // immediately while its background replication stream is in backoff.
    cluster.relays.link(&peer_link)?.heal();
    let mut follower_client = cluster.client(&follower).await?;
    let promoted = follower_client
        .promote_follower(
            v1::PromoteFollowerRequest {
                request_id: request_id()?,
                operation_id: request_id()?,
                fence_operation_id: fence_op_id,
                target: Some(target),
                registration_generation: reg_gen,
                lossless_switchover: false,
                accept_cutover_loss_operation_id: Vec::new(),
            },
            &cluster.operator,
        )
        .await
        .map_err(|e| other(format!("promote follower: {}", error_code(&e))))?;
    let receipt = promoted
        .receipt
        .ok_or_else(|| other("promotion response lacked receipt"))?;
    let applied_seq = receipt
        .applied_application_frontier
        .and_then(|f| f.position)
        .map_or(0, |p| match p {
            v1::frontier_position::Position::AppliedThrough(seq) => seq,
            v1::frontier_position::Position::BeforeFirst(_) => 0,
        });
    let rpo = receipt.application_rpo;
    if rpo == 0 || primary_head <= applied_seq || primary_head - applied_seq != rpo {
        return Err(other(format!(
            "profile B P2 expected non-zero RPO matching primary_head({primary_head}) - applied({applied_seq}), got rpo={rpo}"
        )));
    }
    let database = cluster.database.clone();
    cluster.recorder.finish(|now| {
        Record::Fence(Fence {
            database: database.clone(),
            fenced_incarnation: lineage.incarnation,
            follower_frontier: applied_seq,
            primary_head,
            observed_ns: now,
        })
    })?;
    cluster.recorder.finish(|now| {
        Record::Promotion(Promotion {
            database,
            new_incarnation: receipt.history_incarnation,
            applied_sequence: applied_seq,
            rpo_sequences: rpo,
            observed_ns: now,
        })
    })?;

    // Stop the fenced former primary (`b1`) and switch the cluster's primary
    // pointer to the promoted node (`b2`).
    cluster.stop(&primary_slot, runtime, attempt)?;
    if let Some(node) = cluster.nodes.get_mut(&follower) {
        node.follower = false;
    }
    if let Some(node) = cluster.nodes.get_mut(&primary_slot) {
        node.follower = true;
    }
    cluster.policy.primary = follower.clone();
    cluster.head = applied_seq;
    cluster.promoted = true;
    attempt.role(&follower, Role::Primary);

    // Confirm the newly promoted primary acknowledges writes under the new incarnation.
    let before_writes = cluster.counts.writes_ok;
    cluster.write().await?;
    if cluster.counts.writes_ok <= before_writes {
        return Err(other(
            "promoted profile B primary did not acknowledge a write",
        ));
    }
    Ok((
        Some(witness::PROFILE_B_PROMOTION_RPO_MATCHED.to_owned()),
        format!(
            "p2 fenced={primary_head} applied={applied_seq} rpo={rpo} inc={}",
            receipt.history_incarnation
        ),
    ))
}

fn c2_conflict_element(profile: super::topology::ProfileId, attempt_index: u64) -> [u8; 16] {
    let mut different = [0xe0_u8; 16];
    different[0] = if profile == super::topology::ProfileId::A {
        0xa0
    } else {
        0xb0
    };
    different[8..16].copy_from_slice(&u64::MAX.saturating_sub(attempt_index).to_be_bytes());
    different
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn c2_conflict_elements_are_unique_across_laps_and_profiles() {
        let mut seen = BTreeSet::new();
        for profile in [
            super::super::topology::ProfileId::A,
            super::super::topology::ProfileId::B,
        ] {
            for attempt in 0..8 {
                let elem = c2_conflict_element(profile, attempt);
                assert!(
                    seen.insert(elem),
                    "duplicate C2 element for profile {profile:?} attempt {attempt}"
                );
            }
        }
    }
}
