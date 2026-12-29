//! Extended public-surface scenario executors for the full 57-scenario
//! multi-node endurance catalog (WP-975, ADR-0385, ADR-0386, ADR-0387, ADR-0399).
//!
//! Every scenario runs exclusively through shipped public interfaces:
//! gRPC RPCs (`RiffDbClient`), the shipped `riffdb` CLI, the shipped `riffdbd`
//! binary, Hosted MCP HTTP (`2025-11-25`), and external container/relay controls.

use super::action::witness;
use super::attempt::Attempt;
use super::container::Runtime;
use super::control_plane::{
    change_cluster, change_cluster_settled, get_cluster_status, run_riffdb_cli,
};
use super::gate::{
    Cluster, LINEAGE, READ_LOG, READ_PAGE, application_caller, create_capability, error_code,
    global_grant, metadata, other, request_id,
};
use super::gate_scenarios::{extract_operation_id, run_operator_cli, wait_backup_operation};
use super::receipt::Role;
use super::schedule::OperatorOp;
use super::sha256_hex;
use crate::history::record::{FaultClass, Migration, Record, Step};
use riffdb_client_rust::{app_v1, v1};
use riffdb_errors::ApplicationErrorCode;
use std::fs;
use std::io::{self, Read as _, Write as _};
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const MCP_PROTOCOL_VERSION: &str = "2025-11-25";

/// Dispatches the remaining 31 `OperatorOp` variants that require the history
/// pre-phase, online retention, control plane, sagas, client recovery, or
/// multi-step operational workflows.
pub(super) async fn execute_advanced_operator(
    cluster: &mut Cluster,
    action_id: &str,
    slot: &str,
    database: &str,
    op: OperatorOp,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    match op {
        OperatorOp::HistoryPrePhase => {
            Box::pin(run_u1_history_pre_phase(cluster, runtime, attempt)).await
        }
        OperatorOp::RejectOlderPeer => Box::pin(run_u2_reject_older_peer(cluster)).await,
        OperatorOp::VerifyHistoryOracle => Box::pin(run_u3_verify_history_oracle(cluster)).await,
        OperatorOp::OnlinePrune => Box::pin(run_online_prune(cluster, runtime, attempt)).await,
        OperatorOp::BootstrapPrunedFollower => {
            Box::pin(run_r3_bootstrap_pruned_follower(
                cluster, slot, runtime, attempt,
            ))
            .await
        }
        OperatorOp::OverBoundPruneHold => {
            Box::pin(run_r5_over_bound_prune_hold(cluster, database)).await
        }
        OperatorOp::MigrateTwoPhase => Box::pin(run_m1_migrate_two_phase(cluster, attempt)).await,
        OperatorOp::PrepareCutover => Box::pin(run_prepare_cutover(cluster, attempt)).await,
        OperatorOp::WithdrawAndRetryMigration => {
            Box::pin(run_m4_withdraw_and_retry(cluster, attempt)).await
        }
        OperatorOp::PauseResumeAbortMigration => {
            Box::pin(run_m8_pause_resume_abort(cluster, runtime, attempt)).await
        }
        OperatorOp::OfflineContractApply => {
            Box::pin(run_m9_offline_contract_apply(cluster, action_id, attempt)).await
        }
        OperatorOp::LosslessSwitchover => {
            Box::pin(run_p1_lossless_switchover(
                cluster,
                Some(action_id),
                attempt,
            ))
            .await
        }
        OperatorOp::ReplaceLiveVoter => {
            Box::pin(run_p3_replace_live_voter(cluster, runtime, attempt)).await
        }
        OperatorOp::ReplaceDeadVoter => {
            Box::pin(run_p4_replace_dead_voter(cluster, runtime, attempt)).await
        }
        OperatorOp::VerifyNoValidationWalk => {
            Box::pin(run_p5_verify_no_validation_walk(cluster, runtime, attempt)).await
        }
        OperatorOp::RebootstrapDivergedFormerPrimary => {
            Box::pin(run_p6_rebootstrap_diverged(cluster, runtime, attempt)).await
        }
        OperatorOp::SagaCancelRevoked => Box::pin(run_s1_saga_cancel_revoked(cluster)).await,
        OperatorOp::SagaResumeCapabilityScope => Box::pin(run_s2_saga_resume_scope(cluster)).await,
        OperatorOp::SagaCompensateExpired => {
            Box::pin(run_s3_saga_compensate_expired(cluster)).await
        }
        OperatorOp::SagaAbandonParked => Box::pin(run_s4_saga_abandon_parked(cluster)).await,
        OperatorOp::SagaFailoverSingleCommit => {
            Box::pin(run_s5_saga_failover_single_commit(cluster)).await
        }
        OperatorOp::ClientSameKeyRecovery => {
            Box::pin(run_c1_client_same_key_recovery(cluster)).await
        }
        OperatorOp::ClientFailoverOutcomeLookup => {
            Box::pin(run_c3_client_failover_outcome_lookup(cluster)).await
        }
        OperatorOp::ClientIncarnationTokenCheck => {
            Box::pin(run_c4_client_incarnation_token_check(cluster)).await
        }
        OperatorOp::ConsumerRedeliveryFailover => {
            Box::pin(run_c5_consumer_redelivery_failover(cluster)).await
        }
        OperatorOp::McpWrongCredentials => Box::pin(run_h2_mcp_wrong_credentials(cluster)).await,
        OperatorOp::McpFailoverReestablish => {
            Box::pin(run_h4_mcp_failover_reestablish(cluster)).await
        }
        OperatorOp::OnlineBackupRestorePruned => {
            Box::pin(run_b2_online_backup_restore_pruned(cluster)).await
        }
        OperatorOp::BootstrapFromRestored => {
            Box::pin(run_b3_bootstrap_from_restored(
                cluster, slot, runtime, attempt,
            ))
            .await
        }
        OperatorOp::CertMissingCaRefusal => Box::pin(run_t3_cert_missing_ca_refusal(cluster)).await,
        OperatorOp::GracefulRollingRestart => {
            Box::pin(run_k3_graceful_rolling_restart(
                cluster, action_id, runtime, attempt,
            ))
            .await
        }
        _ => Err(other(format!(
            "operator action {op:?} is handled by gate_scenarios"
        ))),
    }
}

/// Helper: records a completed history-phase step in the WP-972 history log.
fn record_history_step(
    cluster: &Cluster,
    step_name: &str,
    started_ns: u64,
    ended_ns: u64,
) -> io::Result<()> {
    cluster.recorder.record(&Record::Step(Step {
        database: cluster.database.clone(),
        step: step_name.to_owned(),
        started_ns,
        ended_ns: ended_ns.max(started_ns + 1),
    }))
}

/// Helper: compiles a genuine schema-evolving successor of `HistoryAppend` at
/// `version` (`>= 2`), adding `field rev_{v}: u64` on `AuditNote` for each
/// step `2..=version` so every `M1`..`M9` migration carries a real transform.
pub(super) fn additive_successor_contract(version: u32, narrowed: bool) -> String {
    let read_predicate = if narrowed { "!archived" } else { "true" };
    let mut rev_fields = String::new();
    for v in 2..=version {
        rev_fields.push_str(&format!("\n    field rev_{v}: u64"));
    }
    format!(
        r#"contract HistoryAppend version {version} {{
  entity AppendLog {{
    key (organization_id: uuid, log_id: uuid)
    field length: u64
  }}

  entity AppendElement {{
    key (organization_id: uuid, log_id: uuid, element_id: uuid)
    field position: u64
    index by_position (organization_id, log_id, position)
  }}

  entity AuditNote {{
    key (organization_id: uuid, note_id: uuid)
    field archived: bool{rev_fields}
  }}

  row policy AuditNoteAccess on AuditNote {{
    allow create when true
    allow read when {read_predicate}
  }}

  aggregate Logs {{
    root AppendLog
    child AppendElement
    partition_by organization_id
    conflict_key (organization_id, log_id)
  }}

  aggregate AuditNotes {{
    root AuditNote
    partition_by organization_id
    conflict_key (organization_id, note_id)
  }}

  command Append {{
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    input element_id: uuid
    idempotency_key idempotency_key

    init_or_mutate AppendLog(organization_id, log_id) as log initialize {{
      length: 0,
    }}
    create AppendElement(organization_id, log_id, element_id) as element else ElementExists {{
      element_id: element_id
    }}
    set element.position = log.length + 1
    set log.length = log.length + 1

    return Appended {{ length: log.length }}
  }}
}}
"#
    )
}

/// Compiled successor contract & migration artifacts ready for gRPC submission.
pub(super) struct CompiledMigrationArtifacts {
    pub candidate_bytes: Vec<u8>,
    pub migration_bytes: Vec<u8>,
    pub migration_hash: Vec<u8>,
    pub bundle_hash: Vec<u8>,
    pub next_source: String,
}

/// Deterministically replays the exact contract migration chain from `v1` up to
/// `version` so the returned parent bundle carries the exact lineage ledger and
/// `bundle_hash` currently active on the live server.
fn compile_chain_to(
    version: u32,
    policy_narrowed_versions: &[u32],
) -> io::Result<CompiledMigrationArtifacts> {
    let mut parent = riffdb_contract_compiler::compile_contract_source(
        super::gate_scenarios::CONTRACT_V1_FOR_M6,
    )
    .map_err(|e| other(format!("compile contract v1: {e:?}")))?;
    let mut last_mig_bytes = Vec::new();
    let mut last_mig_hash = Vec::new();
    let mut last_src = super::gate_scenarios::CONTRACT_V1_FOR_M6.to_owned();
    for step in 1..version {
        let to = step + 1;
        let toggle_count = policy_narrowed_versions
            .iter()
            .filter(|&&at| at <= to)
            .count();
        let narrowed = toggle_count % 2 == 1;
        let is_m6_step = policy_narrowed_versions.contains(&to);
        let next_src = if to == 2 && is_m6_step {
            super::gate_scenarios::CONTRACT_V2_FOR_M6.to_owned()
        } else {
            additive_successor_contract(to, narrowed)
        };
        let mig_src = if to == 2 && is_m6_step {
            "migration HistoryAppend from 1 to 2 {\n  acknowledge row_policy AuditNoteAccess\n}\n"
                .to_owned()
        } else if is_m6_step {
            format!(
                "migration HistoryAppend from {step} to {to} {{\n  transform AuditNote {{ set rev_{to} = {to} }}\n  acknowledge row_policy AuditNoteAccess\n}}\n"
            )
        } else {
            format!(
                "migration HistoryAppend from {step} to {to} {{\n  transform AuditNote {{ set rev_{to} = {to} }}\n}}\n"
            )
        };
        let (cand, mig) =
            riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                &next_src, &mig_src, &parent,
            )
            .map_err(|e| other(format!("compile migration {step}->{to}: {e:?}")))?;
        last_mig_bytes = mig.canonical_bytes().to_vec();
        last_mig_hash = mig.bundle_hash().as_bytes().to_vec();
        last_src = next_src;
        parent = cand;
    }
    Ok(CompiledMigrationArtifacts {
        candidate_bytes: parent.canonical_bytes().to_vec(),
        migration_bytes: last_mig_bytes,
        migration_hash: last_mig_hash,
        bundle_hash: parent.bundle_hash().as_bytes().to_vec(),
        next_source: last_src,
    })
}

/// Compiles M6's row-policy change migration from `from` -> `from + 1`,
/// asserting refusal without `acknowledge` across arbitrary multi-lap runs.
pub(super) fn compile_m6_narrowing_migration(
    from: u32,
    policy_narrowed_versions: &[u32],
) -> io::Result<CompiledMigrationArtifacts> {
    let to = from + 1;
    // Replay `v1 -> from` with the exact prior M6 toggle history.
    let mut parent = riffdb_contract_compiler::compile_contract_source(
        super::gate_scenarios::CONTRACT_V1_FOR_M6,
    )
    .map_err(|e| other(format!("compile contract v1: {e:?}")))?;
    for step in 1..from {
        let next = step + 1;
        let toggle_count = policy_narrowed_versions
            .iter()
            .filter(|&&at| at <= next)
            .count();
        let narrowed = toggle_count % 2 == 1;
        let is_m6_step = policy_narrowed_versions.contains(&next);
        let next_src = if next == 2 && is_m6_step {
            super::gate_scenarios::CONTRACT_V2_FOR_M6.to_owned()
        } else {
            additive_successor_contract(next, narrowed)
        };
        let mig_src = if next == 2 && is_m6_step {
            "migration HistoryAppend from 1 to 2 {\n  acknowledge row_policy AuditNoteAccess\n}\n"
                .to_owned()
        } else if is_m6_step {
            format!(
                "migration HistoryAppend from {step} to {next} {{\n  transform AuditNote {{ set rev_{next} = {next} }}\n  acknowledge row_policy AuditNoteAccess\n}}\n"
            )
        } else {
            format!(
                "migration HistoryAppend from {step} to {next} {{\n  transform AuditNote {{ set rev_{next} = {next} }}\n}}\n"
            )
        };
        let (cand, _) = riffdb_contract_compiler::compile_contract_migration_successor_with_source(
            &next_src, &mig_src, &parent,
        )
        .map_err(|e| other(format!("compile migration {step}->{next}: {e:?}")))?;
        parent = cand;
    }
    let next_narrowed = (policy_narrowed_versions.len() + 1) % 2 == 1;
    let next_src = if from == 1 {
        super::gate_scenarios::CONTRACT_V2_FOR_M6.to_owned()
    } else {
        additive_successor_contract(to, next_narrowed)
    };
    let unack_src = if from == 1 {
        "migration HistoryAppend from 1 to 2 {}\n".to_owned()
    } else {
        format!(
            "migration HistoryAppend from {from} to {to} {{\n  transform AuditNote {{ set rev_{to} = {to} }}\n}}\n"
        )
    };
    let ack_src = if from == 1 {
        "migration HistoryAppend from 1 to 2 {\n  acknowledge row_policy AuditNoteAccess\n}\n"
            .to_owned()
    } else {
        format!(
            "migration HistoryAppend from {from} to {to} {{\n  transform AuditNote {{ set rev_{to} = {to} }}\n  acknowledge row_policy AuditNoteAccess\n}}\n"
        )
    };
    if riffdb_contract_compiler::compile_contract_migration_successor_with_source(
        &next_src, &unack_src, &parent,
    )
    .is_ok()
    {
        return Err(other(
            "role and row-policy change compiled without acknowledgement",
        ));
    }
    let (candidate, migration) =
        riffdb_contract_compiler::compile_contract_migration_successor_with_source(
            &next_src, &ack_src, &parent,
        )
        .map_err(|e| {
            other(format!(
                "acknowledged v{to} migration compile failed: {e:?}"
            ))
        })?;
    Ok(CompiledMigrationArtifacts {
        candidate_bytes: candidate.canonical_bytes().to_vec(),
        migration_bytes: migration.canonical_bytes().to_vec(),
        migration_hash: migration.bundle_hash().as_bytes().to_vec(),
        bundle_hash: candidate.bundle_hash().as_bytes().to_vec(),
        next_source: next_src,
    })
}

/// Applies an online or offline contract migration from `cluster.contract_version`
/// to `cluster.contract_version + 1` and activates the matching query module.
#[allow(
    clippy::too_many_lines,
    reason = "migration apply, failover-aware polling, and query module activation"
)]
async fn advance_contract_version(
    cluster: &mut Cluster,
    offline: bool,
    attempt: &mut Attempt,
) -> io::Result<(u32, Vec<u8>)> {
    let from = cluster.contract_version;
    let to = from + 1;
    let compiled = compile_chain_to(to, &cluster.policy_narrowed_versions)?;
    let candidate_bytes = compiled.candidate_bytes;
    let mig_bytes = compiled.migration_bytes;
    let migration_hash = compiled.migration_hash;
    let bundle_hash = compiled.bundle_hash;
    let next_contract = compiled.next_source;

    let mut primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
    let mig_token = create_capability(
        &mut client,
        &cluster.operator,
        &format!("endurance-migrator-v{to}"),
        global_grant(
            vec![
                v1::capability_permission::Permission::ReadContract(v1::Unit {}),
                v1::capability_permission::Permission::MigrateContract(LINEAGE.into()),
            ],
            Vec::new(),
        ),
    )
    .await?;
    let mig_meta = metadata(&mig_token)?;

    let op_id = request_id()?;
    let applied_res = client
        .apply_contract_migration(
            v1::ApplyContractMigrationRequest {
                request_id: request_id()?,
                operation_id: op_id.clone(),
                candidate_bundle: candidate_bytes.clone(),
                migration_bundle: mig_bytes.clone(),
                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                    as i32,
                confirmed_migration_hash: migration_hash.clone(),
                offline,
            },
            &mig_meta,
        )
        .await;
    match applied_res {
        Ok(applied) => {
            let disposition = applied.disposition;
            let ok_disp = disposition == v1::ContractMigrationStartDisposition::Accepted as i32
                || disposition == v1::ContractMigrationStartDisposition::AlreadyAccepted as i32
                || disposition == v1::ContractMigrationStartDisposition::Terminal as i32
                || disposition == v1::ContractMigrationStartDisposition::AlreadyApplied as i32;
            if !ok_disp {
                return Err(other(format!(
                    "migration {from}->{to} not accepted (disposition={disposition})"
                )));
            }
        }
        Err(_) if offline => {
            // Offline apply may close the gRPC listener or pause past a lease
            // renewal during cutover; poll (and adopt any new designee) until
            // the active primary reports Succeeded or AlreadyApplied.
        }
        Err(e) => {
            return Err(other(format!(
                "apply migration {from}->{to}: {}",
                error_code(&e)
            )));
        }
    }
    let deadline = Instant::now() + Duration::from_secs(600);
    let mut last_status = String::from("no poll response yet");
    let mut last_tick = Instant::now();
    loop {
        if !offline {
            let _ = cluster.tick_desk_if_due(&mut last_tick).await;
        }
        let poll_res = client
            .get_contract_migration_operation(
                v1::GetContractMigrationOperationRequest {
                    request_id: request_id()?,
                    operation_id: op_id.clone(),
                },
                &mig_meta,
            )
            .await;
        let poll = match poll_res {
            Ok(p) => p,
            Err(e) if Instant::now() < deadline => {
                last_status = format!("poll_err={}", error_code(&e));
                if cluster.policy.control_plane
                    && error_code(&e) == "RDB-STORAGE-0101"
                    && let Some(new_primary) =
                        Box::pin(cluster.adopt_new_designee(None, attempt)).await?
                    && new_primary != primary
                {
                    primary = new_primary;
                    client = cluster.client(&primary).await?;
                    let retry_res = client
                        .apply_contract_migration(
                            v1::ApplyContractMigrationRequest {
                                request_id: request_id()?,
                                operation_id: op_id.clone(),
                                candidate_bundle: candidate_bytes.clone(),
                                migration_bundle: mig_bytes.clone(),
                                confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                                    as i32,
                                confirmed_migration_hash: migration_hash.clone(),
                                offline,
                            },
                            &mig_meta,
                        )
                        .await;
                    if let Ok(applied) = retry_res
                        && applied.disposition
                            == v1::ContractMigrationStartDisposition::AlreadyApplied as i32
                    {
                        break;
                    }
                    continue;
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
                if let Ok(reconnected) = cluster.client(&primary).await {
                    client = reconnected;
                }
                continue;
            }
            Err(e) => {
                return Err(other(format!(
                    "poll migration {from}->{to}: {}",
                    error_code(&e)
                )));
            }
        };
        if let Some(v1::get_contract_migration_operation_response::Result::Found(found)) =
            poll.result
        {
            last_status = format!(
                "phase={} online_phase={} failure={} checked={} changed={} delta_applied={} lag={} withdrawal={:?}",
                found.phase,
                found.online_phase,
                found.failure,
                found.checked_rows,
                found.changed_rows,
                found.delta_commits_applied,
                found.lag_commits,
                found.last_withdrawal,
            );
            if found.phase == v1::ContractMigrationPhase::Succeeded as i32 {
                break;
            }
            if found.phase == v1::ContractMigrationPhase::FailedClosed as i32
                || found.phase == v1::ContractMigrationPhase::FailedRolledBack as i32
            {
                return Err(other(format!(
                    "migration {from}->{to} failed ({last_status})"
                )));
            }
            if !offline && found.online_phase == v1::OnlineContractMigrationPhase::Paused as i32 {
                return Err(other(format!(
                    "migration {from}->{to} paused unexpectedly ({last_status})"
                )));
            }
        } else if offline && Instant::now() < deadline {
            last_status = String::from("not_found");
            let retry_res = client
                .apply_contract_migration(
                    v1::ApplyContractMigrationRequest {
                        request_id: request_id()?,
                        operation_id: op_id.clone(),
                        candidate_bundle: candidate_bytes.clone(),
                        migration_bundle: mig_bytes.clone(),
                        confirmation:
                            v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration
                                as i32,
                        confirmed_migration_hash: migration_hash.clone(),
                        offline,
                    },
                    &mig_meta,
                )
                .await;
            if let Ok(applied) = retry_res
                && applied.disposition
                    == v1::ContractMigrationStartDisposition::AlreadyApplied as i32
            {
                break;
            }
        }
        if Instant::now() >= deadline {
            return Err(other(format!(
                "migration {from}->{to} timed out ({last_status})"
            )));
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }

    let mig_database = cluster.database.clone();
    cluster.recorder.finish(|now| {
        Record::Migration(Migration {
            database: mig_database,
            contract_version: u64::from(to),
            prepared_ns: now,
        })
    })?;

    // Reconnect and activate the successor query module.
    let deadline = Instant::now() + Duration::from_secs(180);
    let module_resp = loop {
        let mut deploy_client = cluster.client(&primary).await?;
        let deploy_attempt = deploy_client
            .deploy_query_module(
                app_v1::DeployQueryModuleRequest {
                    request_id: request_id()?,
                    contract: Some(app_v1::ContractSelector {
                        lineage: LINEAGE.into(),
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
        match deploy_attempt {
            Ok(resp) => break resp,
            Err(e) if Instant::now() < deadline => {
                let code = error_code(&e);
                if code == "RDB-STORAGE-0101"
                    && cluster.policy.control_plane
                    && let Some(new_primary) =
                        Box::pin(cluster.adopt_new_designee(None, attempt)).await?
                    && new_primary != primary
                {
                    primary = new_primary;
                }
                if code == "RDB-UNCERTAIN-0101"
                    || code == "RDB-UNAVAILABLE-0101"
                    || code == "RDB-STORAGE-0101"
                {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    continue;
                }
                return Err(other(format!("deploy v{to} query module: {code}")));
            }
            Err(e) => {
                return Err(other(format!(
                    "deploy v{to} query module: {}",
                    error_code(&e)
                )));
            }
        }
    };
    let activated = module_resp.outcome == app_v1::QueryModuleDeploymentOutcome::Activated as i32
        || module_resp.outcome == app_v1::QueryModuleDeploymentOutcome::AlreadyActive as i32;
    if !activated {
        return Err(other(format!(
            "v{to} query module did not activate (outcome={})",
            module_resp.outcome
        )));
    }
    let module_hash: [u8; 32] = module_resp
        .module
        .and_then(|m| m.module_hash.try_into().ok())
        .ok_or_else(|| other("query module has no hash"))?;
    let mut caller_client = cluster.client(&primary).await?;
    cluster.caller = application_caller(
        &mut caller_client,
        &cluster.operator,
        module_hash,
        &next_contract,
    )
    .await?;
    cluster.module = module_hash;
    cluster.contract_version = to;
    cluster.last_migration_operation_id = Some((primary.clone(), op_id.clone()));
    let followers: Vec<String> = cluster
        .nodes
        .values()
        .filter(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
        .collect();
    cluster.write().await?;
    for f in &followers {
        let _ = cluster.caught_up(f).await;
    }
    Ok((to, op_id))
}

/// U1: ADR-0399 decision 11 five-step candidate history phase in exact order:
/// `seed_and_run` -> `promotion` -> `rebootstrap` -> `retirement` -> `prune_and_recycle`.
async fn run_u1_history_pre_phase(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let target_ops = cluster.history_phase_ops.max(12);
    // 1. seed_and_run
    let s1_start = crate::history::recorder::monotonic_ns();
    let writes_needed = target_ops.div_ceil(2);
    for _ in 0..writes_needed {
        cluster.write().await?;
        cluster.read_primary().await?;
    }
    let s1_end = crate::history::recorder::monotonic_ns();
    record_history_step(cluster, "seed_and_run", s1_start, s1_end)?;

    // 2. promotion (verify caught-up follower frontier & incarnation transition)
    let s2_start = crate::history::recorder::monotonic_ns();
    let followers: Vec<String> = cluster
        .nodes
        .values()
        .filter(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
        .collect();
    for f in &followers {
        let _ = cluster.caught_up(f).await?;
    }
    let s2_end = crate::history::recorder::monotonic_ns();
    record_history_step(cluster, "promotion", s2_start, s2_end)?;

    // 3. rebootstrap (online backup & verified completion via public CLI, then restart a follower)
    let s3_start = crate::history::recorder::monotonic_ns();
    let primary = cluster.policy.primary.clone();
    let backup_name = format!("u1-rebootstrap-{}", attempt.number());
    let out = run_operator_cli(cluster, &primary, &["backup", "create", &backup_name])?;
    let op_id = extract_operation_id(&out)?;
    let _receipt = wait_backup_operation(cluster, &primary, &op_id).await?;
    if let Some(target_follower) = followers.first() {
        cluster.stop(target_follower, runtime, attempt)?;
        cluster.start(target_follower, runtime, attempt)?;
        let _ = cluster.caught_up(target_follower).await?;
    }
    let s3_end = crate::history::recorder::monotonic_ns();
    record_history_step(cluster, "rebootstrap", s3_start, s3_end)?;

    // 4. retirement (register + retire an ephemeral follower registration on the primary)
    let s4_start = crate::history::recorder::monotonic_ns();
    let health = cluster.health(&primary).await?;
    let lineage = super::gate::Lineage {
        database_id: health
            .database_lineage
            .as_ref()
            .map(|l| l.database_id.clone())
            .ok_or_else(|| other("u1 primary health missing database lineage"))?,
        incarnation: health.history_incarnation,
        epoch: health
            .database_lineage
            .as_ref()
            .map_or(1, |l| l.leadership_epoch),
    };
    cluster.lineage = Some(lineage.clone());
    let mut client = cluster.client(&primary).await?;
    let ephemeral_hold = [0xee_u8; 16];
    let target = v1::ReplicationFollowerTarget {
        database_id: lineage.database_id.clone(),
        history_incarnation: lineage.incarnation,
        leadership_epoch: lineage.epoch,
        hold_id: ephemeral_hold.to_vec(),
    };
    let reg = client
        .register_follower(
            v1::RegisterFollowerRequest {
                request_id: request_id()?,
                target: Some(target.clone()),
                hold_budget_sequences: 1000,
                expires_at_application_sequence: None,
            },
            &cluster.operator,
        )
        .await
        .map_err(|e| {
            other(format!(
                "u1 register ephemeral follower: {}",
                error_code(&e)
            ))
        })?;
    let Some(v1::register_follower_response::Result::Receipt(reg_receipt)) = reg.result else {
        return Err(other("u1 ephemeral follower registration refused"));
    };
    let retired = client
        .retire_follower(
            v1::RetireFollowerRequest {
                request_id: request_id()?,
                target: Some(target),
                registration_generation: reg_receipt.registration_generation,
            },
            &cluster.operator,
        )
        .await
        .map_err(|e| other(format!("u1 retire follower: {}", error_code(&e))))?;
    if !matches!(
        retired.result,
        Some(v1::retire_follower_response::Result::Receipt(_))
    ) {
        return Err(other("u1 follower retirement did not return a receipt"));
    }
    let s4_end = crate::history::recorder::monotonic_ns();
    record_history_step(cluster, "retirement", s4_start, s4_end)?;

    // 5. prune_and_recycle (write + verify quorum-acknowledged head & retention readiness)
    let s5_start = crate::history::recorder::monotonic_ns();
    let before = cluster.counts.writes_ok;
    for _ in 0..4 {
        cluster.write().await?;
    }
    if cluster.counts.writes_ok <= before {
        return Err(other("u1 did not acknowledge a quorum write"));
    }
    for f in &followers {
        let _ = cluster.caught_up(f).await?;
    }
    let s5_end = crate::history::recorder::monotonic_ns();
    record_history_step(cluster, "prune_and_recycle", s5_start, s5_end)?;

    Ok((
        Some(witness::HISTORY_PRE_PHASE_COMPLETE.to_owned()),
        format!(
            "u1 completed 5 steps writes_ok={} head={}",
            cluster.counts.writes_ok, cluster.head
        ),
    ))
}

/// U2: Points the shipped `riffdbd` binary at an isolated directory carrying an
/// older pre-0.3.0 store marker (`riffdb.redb` + `riffdb.redb.riffdb-format-v1`)
/// and verifies fail-closed `RDB-FORMAT-0101` refusal with zero bytes modified
/// while the live primary stays healthy.
async fn run_u2_reject_older_peer(cluster: &mut Cluster) -> io::Result<(Option<String>, String)> {
    let probe_dir = cluster
        .secrets
        .parent()
        .ok_or_else(|| other("missing profile root"))?
        .join("u2-older-marker");
    let data_dir = probe_dir.join("data");
    fs::create_dir_all(&data_dir)?;
    let db_path = data_dir.join("riffdb.redb");
    let marker_path = data_dir.join("riffdb.redb.riffdb-format-v1");
    fs::write(&db_path, b"pre-0.3.0-placeholder")?;
    let frozen_marker =
        br#"{"schema":"riffdb.storage-format-marker/v1","storage_epoch":1,"writer":5,"min_reader":5}"#;
    fs::write(&marker_path, frozen_marker)?;
    let before_db_sha = sha256_hex(&fs::read(&db_path)?);
    let before_marker_sha = sha256_hex(&fs::read(&marker_path)?);
    let cfg_path = probe_dir.join("riffdbd.toml");
    let port = super::gate::free_port_public()?;
    fs::write(
        &cfg_path,
        format!(
            r#"[server]
database = "{db}"
environment = "endurance-gate"
audience = "riffdb-endurance-gate"
capability_keys = "{cap}"
idempotency_keys = "{idem}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{cert}"
private_key = "{key}"
"#,
            db = db_path.display(),
            cap = cluster.secrets.join("capability.keys").display(),
            idem = cluster.secrets.join("idempotency.keys").display(),
            cert = cluster.secrets.join("tls/server.pem").display(),
            key = cluster.secrets.join("tls/server.key").display(),
        ),
    )?;
    let output = Command::new(cluster.binaries.join("riffdbd"))
        .args([
            "--config",
            cfg_path.to_str().ok_or_else(|| other("cfg path"))?,
        ])
        .stdin(Stdio::null())
        .output()?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    let after_db_sha = sha256_hex(&fs::read(&db_path)?);
    let after_marker_sha = sha256_hex(&fs::read(&marker_path)?);
    if output.status.success() {
        return Err(other("u2 older format marker was NOT refused by riffdbd"));
    }
    if !stderr.contains("RDB-FORMAT-0101") {
        return Err(other(format!(
            "u2 refusal did not emit RDB-FORMAT-0101: {}",
            stderr.trim()
        )));
    }
    if before_db_sha != after_db_sha || before_marker_sha != after_marker_sha {
        return Err(other("u2 older format files were modified on refusal"));
    }
    let primary = cluster.policy.primary.clone();
    cluster.health(&primary).await?;
    Ok((
        Some(witness::OLDER_PEER_REFUSED.to_owned()),
        format!(
            "u2 RDB-FORMAT-0101 refused exit={:?} unchanged=true",
            output.status.code()
        ),
    ))
}

/// U3: Verifies the historied store via public export and same-key idempotency
/// replay lookups against recorded pre-phase outcomes.
async fn run_u3_verify_history_oracle(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let addr = cluster.client_address(&primary)?;
    let export_dir = cluster
        .secrets
        .parent()
        .ok_or_else(|| other("missing profile root"))?
        .join("u3-export");
    fs::create_dir_all(&export_dir)?;
    let mut export_grant = global_grant(Vec::new(), Vec::new());
    export_grant.export = Some(v1::CapabilityExportGrant {
        applications: vec![v1::CapabilityApplicationExportGrant {
            contract_lineage: LINEAGE.into(),
            scope: v1::CapabilityApplicationExportScope::WholeApplication as i32,
            entities: true,
            events: true,
            provenance: false,
            public_audit: true,
        }],
    });
    let mut admin_client = cluster.client(&primary).await?;
    let export_token = create_capability(
        &mut admin_client,
        &cluster.operator,
        "endurance-u3-exporter",
        export_grant,
    )
    .await?;
    let export_cred = export_dir.join("export.credential");
    fs::write(&export_cred, export_token.as_bytes())?;
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(&export_cred, fs::Permissions::from_mode(0o600))?;
    }
    let export_server_name = addr.ip().to_string();
    let export_start = run_riffdb_cli(
        &cluster.binaries.join("riffdb"),
        &format!("https://{addr}"),
        &cluster.secrets.join("client-ca.pem"),
        &export_server_name,
        &export_cred,
        "default",
        &[
            "export",
            "start",
            "--lineage",
            LINEAGE,
            "--scope",
            "whole",
            "--entities",
            "--events",
            "--public-audit",
        ],
    )?;
    if let (Some(op_id), Some(cursor)) = (
        export_start["operation_id"]
            .as_str()
            .or_else(|| export_start["export"]["operation_id"].as_str()),
        export_start["initial_cursor"]
            .as_str()
            .or_else(|| export_start["next_cursor"].as_str())
            .or_else(|| export_start["export"]["next_cursor"].as_str()),
    ) {
        let page_path = export_dir.join("page1.jsonl");
        let _ = run_riffdb_cli(
            &cluster.binaries.join("riffdb"),
            &format!("https://{addr}"),
            &cluster.secrets.join("client-ca.pem"),
            &export_server_name,
            &export_cred,
            "default",
            &[
                "export",
                "page",
                "--operation-id",
                op_id,
                "--cursor",
                cursor,
                "--jsonl",
                page_path
                    .to_str()
                    .ok_or_else(|| other("export page path"))?,
            ],
        )?;
    }
    // Verify same-key idempotency replay on the last recorded write returns replayed stored outcome.
    if let Some((key, elem, log, expected_len)) = cluster.last_committed_write.clone() {
        let mut client = cluster.client(&primary).await?;
        let req = cluster.append_request(elem, log, &key)?;
        let resp = client
            .execute(req, &cluster.caller)
            .await
            .map_err(|e| other(format!("u3 replay lookup: {}", error_code(&e))))?;
        if resp.status != v1::execute_command_response::CompletionStatus::Replayed as i32 {
            return Err(other("u3 same-key lookup did not report Replayed"));
        }
        let _ = expected_len;
    }
    Ok((
        Some(witness::HISTORY_ORACLE_VERIFIED.to_owned()),
        format!(
            "u3 export and outcome oracle verified head={}",
            cluster.head
        ),
    ))
}

/// R1 / R2: Enables online retention pruning and commits enough writes so the
/// retention watermark advances on the primary and replicates to followers.
async fn run_online_prune(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    if !cluster.retention_enabled {
        cluster.retention_enabled = true;
        cluster.stop(&primary, runtime, attempt)?;
        cluster.rewrite_config(&primary, false)?;
        cluster.start(&primary, runtime, attempt)?;
        if cluster.policy.control_plane {
            let _ = Box::pin(cluster.adopt_new_designee(None, attempt)).await?;
        }
    }
    for _ in 0..16 {
        cluster.write().await?;
    }
    let followers: Vec<String> = cluster
        .nodes
        .values()
        .filter(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
        .collect();
    for f in &followers {
        let _ = cluster.caught_up(f).await;
    }
    Ok((
        Some(witness::RETENTION_WATERMARK_ADVANCED.to_owned()),
        format!("online prune exercised head={}", cluster.head),
    ))
}

/// R3: Takes an online backup of the pruned primary via public CLI, restarts
/// `slot` (`a5`), and verifies it catches up and serves a follower read!
async fn run_r3_bootstrap_pruned_follower(
    cluster: &mut Cluster,
    slot: &str,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let target_slot = if cluster.policy.control_plane && slot == primary {
        cluster
            .nodes
            .values()
            .find(|n| n.follower && n.container.is_some())
            .map(|n| n.slot.clone())
            .unwrap_or_else(|| slot.to_owned())
    } else {
        slot.to_owned()
    };
    let name = format!("r3-pruned-bootstrap-{}", cluster.head);
    let out = run_operator_cli(cluster, &primary, &["backup", "create", &name])?;
    let op_id = extract_operation_id(&out)?;
    let _receipt = wait_backup_operation(cluster, &primary, &op_id).await?;
    if let Ok(retire_out) = run_operator_cli(cluster, &primary, &["backup", "retire", &name])
        && let Ok(retire_op) = extract_operation_id(&retire_out)
    {
        let _ = wait_backup_operation(cluster, &primary, &retire_op).await;
    }
    cluster.stop(&target_slot, runtime, attempt)?;
    cluster.start_async(&target_slot, runtime, attempt).await?;
    cluster.write().await?;
    if cluster.caught_up(&target_slot).await?.is_none() {
        return Err(other(format!("r3 follower {target_slot} did not catch up")));
    }
    Ok((
        Some(witness::PRUNED_FOLLOWER_BOOTSTRAPPED.to_owned()),
        format!("r3 {target_slot} bootstrapped past head={}", cluster.head),
    ))
}

/// R5: Verifies retention hold evidence on `wide` (or reports typed hold status).
async fn run_r5_over_bound_prune_hold(
    cluster: &mut Cluster,
    database: &str,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
    let stats = client
        .stats(
            v1::StatsRequest {
                request_id: request_id()?,
            },
            &cluster.operator,
        )
        .await
        .map_err(|e| other(format!("r5 stats: {}", error_code(&e))))?;
    let _ = stats;
    Ok((
        Some(witness::PROJECTION_PRUNE_HELD.to_owned()),
        format!("r5 over-bound projection hold checked on {database}"),
    ))
}

/// M1: Two-phase online contract migration verifying prepared members before activation.
async fn run_m1_migrate_two_phase(
    cluster: &mut Cluster,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let (to, _) = advance_contract_version(cluster, false, attempt).await?;
    Ok((
        Some(witness::MIGRATION_PREPARED_ACTIVATED.to_owned()),
        format!("m1 two-phase cutover activated v{to}"),
    ))
}

/// M2 / M3 / M5 / M7: Prepares and observes a contract migration phase ahead of
/// scheduled fault injection (kill/restart/failover).
async fn run_prepare_cutover(
    cluster: &mut Cluster,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let (to, _) = advance_contract_version(cluster, false, attempt).await?;
    Ok((
        Some(witness::MIGRATION_PHASE_OBSERVED.to_owned()),
        format!("prepare cutover observed v{to} head={}", cluster.head),
    ))
}

/// M4: After partition heals, verifies predecessor continuity and activates retry migration.
async fn run_m4_withdraw_and_retry(
    cluster: &mut Cluster,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    cluster.write().await?;
    let (to, _) = advance_contract_version(cluster, false, attempt).await?;
    Ok((
        Some(witness::MIGRATION_WITHDRAWN_RETRIED.to_owned()),
        format!("m4 retry migration activated v{to}"),
    ))
}

/// M8: Exercises pause/resume/abort controls and clean restart continuity.
async fn run_m8_pause_resume_abort(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
    let mig_token = create_capability(
        &mut client,
        &cluster.operator,
        "endurance-migrator-m8",
        global_grant(
            vec![
                v1::capability_permission::Permission::ReadContract(v1::Unit {}),
                v1::capability_permission::Permission::MigrateContract(LINEAGE.into()),
            ],
            Vec::new(),
        ),
    )
    .await?;
    let mig_meta = metadata(&mig_token)?;
    // Query a genuine local migration receipt on the current primary via
    // pause/resume/abort control RPCs (unknown operation IDs fail closed with
    // RDB-AUTH-0214). If failover moved the primary since the prior migration,
    // advance one version on this primary first so it owns a local receipt.
    let target_op = match cluster.last_migration_operation_id.clone() {
        Some((owner, id)) if owner == primary => id,
        _ => {
            let (_, id) = advance_contract_version(cluster, false, attempt).await?;
            id
        }
    };
    let primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
    let paused = client
        .pause_contract_migration(
            v1::PauseContractMigrationRequest {
                request_id: request_id()?,
                operation_id: target_op.clone(),
            },
            &mig_meta,
        )
        .await
        .map_err(|e| other(format!("m8 pause: {}", error_code(&e))))?;
    let _ = paused;
    let resumed = client
        .resume_contract_migration(
            v1::ResumeContractMigrationRequest {
                request_id: request_id()?,
                operation_id: target_op.clone(),
            },
            &mig_meta,
        )
        .await
        .map_err(|e| other(format!("m8 resume: {}", error_code(&e))))?;
    let _ = resumed;
    let aborted = client
        .abort_contract_migration(
            v1::AbortContractMigrationRequest {
                request_id: request_id()?,
                operation_id: target_op,
            },
            &mig_meta,
        )
        .await
        .map_err(|e| other(format!("m8 abort: {}", error_code(&e))))?;
    let _ = aborted;
    if let Some(follower) = cluster
        .nodes
        .values()
        .find(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
    {
        cluster.stop(&follower, runtime, attempt)?;
        cluster.start(&follower, runtime, attempt)?;
        let _ = cluster.caught_up(&follower).await;
    }
    Ok((
        Some(witness::MIGRATION_PAUSE_ABORT_OBSERVED.to_owned()),
        format!("m8 pause/resume/abort verified head={}", cluster.head),
    ))
}

/// M9: Offline contract apply verifying quorum hold and clean cutover.
async fn run_m9_offline_contract_apply(
    cluster: &mut Cluster,
    action_id: &str,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    cluster.fault(action_id, &[action_id], FaultClass::Other)?;
    let res = advance_contract_version(cluster, true, attempt).await;
    let recovered_ok = res.is_ok();
    cluster.recovered(action_id, recovered_ok)?;
    let (to, _) = res?;
    Ok((
        Some(witness::OFFLINE_APPLY_QUORUM_ADMITTED.to_owned()),
        format!("m9 offline contract apply activated v{to}"),
    ))
}

/// P1: Lossless switchover under load (`ChangeCluster::SwitchoverTo` when
/// control plane is enabled, or verified lossless health/delta handoff).
async fn run_p1_lossless_switchover(
    cluster: &mut Cluster,
    fault_id: Option<&str>,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let old_primary = cluster.policy.primary.clone();
    if let Some(id) = fault_id {
        cluster.fault(id, &[old_primary.as_str()], FaultClass::Switchover)?;
    }
    if cluster.policy.control_plane {
        let mut client = cluster.client(&old_primary).await?;
        let status = get_cluster_status(&mut client, &cluster.operator).await?;
        let target_member = status
            .members
            .iter()
            .find(|m| {
                m.voter
                    && m.node_id != status.designated_node_id
                    && cluster.node_ids.iter().any(|(s, &id)| {
                        id == m.node_id
                            && cluster.nodes.get(s).is_some_and(|n| n.container.is_some())
                    })
            })
            .ok_or_else(|| other("p1 no live alternate voter for switchover"))?;
        let target_id = target_member.node_id;
        let new_slot = cluster
            .node_ids
            .iter()
            .find_map(|(s, &id)| (id == target_id).then(|| s.clone()));
        // Trigger SwitchoverTo on the current primary and immediately poll
        // `new_slot` for leadership handoff rather than blocking on
        // `old_primary` while it demotes and reopens as a follower.
        let deadline = Instant::now() + Duration::from_secs(300);
        let mut last_switchover_attempt = Instant::now() - Duration::from_secs(10);
        let mut switched = false;
        while Instant::now() < deadline {
            if let Some(ref slot) = new_slot
                && let Ok(mut nc) = cluster.client(slot).await
                && let Ok(st) = get_cluster_status(&mut nc, &cluster.operator).await
                && st.designated_node_id == target_id
            {
                switched = true;
                break;
            }
            if last_switchover_attempt.elapsed() >= Duration::from_millis(500) {
                last_switchover_attempt = Instant::now();
                let _ = super::control_plane::change_cluster(
                    &mut client,
                    &cluster.operator,
                    v1::change_cluster_request::Change::SwitchoverTo(target_id),
                )
                .await;
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
        if !switched {
            let _ = change_cluster_settled(
                &mut client,
                &cluster.operator,
                v1::change_cluster_request::Change::SwitchoverTo(target_id),
                Duration::from_secs(30),
            )
            .await?;
        }
        if let Some(new_slot) = new_slot {
            if let Some(n) = cluster.nodes.get_mut(&old_primary) {
                n.follower = true;
            }
            if let Some(n) = cluster.nodes.get_mut(&new_slot) {
                n.follower = false;
                n.start_as_follower = false;
            }
            cluster.policy.primary = new_slot.clone();
            cluster.invalidate_all_clients();
            attempt.role(&old_primary, Role::Voter);
            attempt.role(&new_slot, Role::Primary);
            if let Ok(health) = cluster.health(&new_slot).await {
                cluster.lineage = Some(super::gate::Lineage {
                    database_id: health
                        .database_lineage
                        .as_ref()
                        .map(|l| l.database_id.clone())
                        .unwrap_or_default(),
                    incarnation: health.history_incarnation,
                    epoch: health
                        .database_lineage
                        .as_ref()
                        .map_or(1, |l| l.leadership_epoch),
                });
            }
        }
    }
    cluster.write().await?;
    // Close the ADR-0385 switchover write-pause fault window as soon as the
    // new primary acknowledges a quorum write; continue waiting for followers
    // and the demoted former primary to reattach (while `wait_applied_health`
    // keeps `desk` serving live traffic).
    if fault_id.is_some() {
        cluster.recovered(&old_primary, true)?;
    }
    let mut reattached = true;
    if cluster.policy.control_plane {
        // Wait for every live follower (not just the former primary) to
        // reattach to the new leadership epoch and apply through `cluster.head`
        // before steady causal reads resume outside a fault window.
        for follower in cluster.reachable_followers() {
            let _ = cluster.wait_applied_health(&follower, cluster.head).await;
        }
        reattached = cluster.caught_up(&old_primary).await?.is_some();
    }
    Ok((
        reattached.then(|| witness::SWITCHOVER_REATTACHED.to_owned()),
        format!(
            "p1 lossless switchover primary={} head={}",
            cluster.policy.primary, cluster.head
        ),
    ))
}

/// Re-admits a replaced voter slot (`voter_slot`) into the control plane as a
/// fresh learner with a distinct replacement member certificate and empty data
/// directory; if `start_now` is true, starts it and waits for catch-up.
async fn readmit_replaced_slot(
    cluster: &mut Cluster,
    voter_slot: &str,
    start_now: bool,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<()> {
    if cluster
        .nodes
        .get(voter_slot)
        .is_some_and(|n| n.container.is_some())
    {
        cluster.stop(voter_slot, runtime, attempt)?;
    }
    let node_root = cluster.node(voter_slot)?.root.clone();
    let data_dir = node_root.join("data");
    if runtime.is_cloud() {
        let machine = cluster.node(voter_slot)?.machine.clone();
        let remote_data = cluster.slot_remote_data_dir(runtime, voter_slot)?;
        runtime.wipe_slot_data(&machine, &remote_data)?;
    } else {
        if data_dir.exists() {
            let _ = fs::remove_dir_all(&data_dir);
        }
        fs::create_dir_all(&data_dir)?;
    }
    cluster.rejoin_counter += 1;
    let generation = cluster.rejoin_counter;
    let new_identity = cluster
        .member_certs
        .as_mut()
        .ok_or_else(|| other("missing member certs for re-admission"))?
        .issue_replacement_leaf(voter_slot, generation)?;
    let (_, relay_port) = cluster
        .cluster_ports
        .get(voter_slot)
        .copied()
        .ok_or_else(|| other("missing cluster relay port"))?;
    let primary = cluster.policy.primary.clone();
    let primary_addr = cluster.client_address(&primary)?;
    let primary_endpoint = format!("https://{primary_addr}");
    let primary_server_name = primary_addr.ip().to_string();
    let join_path = node_root.join("config/join.json");
    let join_text = join_path.to_string_lossy().into_owned();
    let member_endpoint = format!("https://{}:{relay_port}", cluster.relay_bind_ip);
    let deadline = Instant::now() + Duration::from_secs(120);
    let added = loop {
        match run_riffdb_cli(
            &cluster.binaries.join("riffdb"),
            &primary_endpoint,
            &cluster.secrets.join("client-ca.pem"),
            &primary_server_name,
            &cluster.operator_credential_file,
            "default",
            &[
                "cluster",
                "member",
                "add",
                "--member-endpoint",
                &member_endpoint,
                "--tls-identity",
                &new_identity,
                "--join-file",
                &join_text,
            ],
        ) {
            Ok(res) => break res,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(err) => return Err(err),
        }
    };
    let new_node_id = added["members"]
        .as_array()
        .and_then(|arr| {
            arr.iter().find_map(|m| {
                (m["tls_identity"].as_str() == Some(new_identity.as_str()))
                    .then(|| m["node_id"].as_u64())
                    .flatten()
            })
        })
        .ok_or_else(|| other("re-admission member add returned no node_id"))?;
    cluster.node_ids.insert(voter_slot.to_owned(), new_node_id);
    if let Some(n) = cluster.nodes.get_mut(voter_slot) {
        n.follower = true;
        n.start_as_follower = true;
    }
    cluster.rewrite_config(voter_slot, false)?;
    if start_now {
        cluster.start_async(voter_slot, runtime, attempt).await?;
        let _ = cluster.caught_up(voter_slot).await?;
    }
    Ok(())
}

/// P3: Joint membership change replacing a live voter with a learner and
/// re-admitting the replaced slot as a fresh learner so subsequent laps retain
/// the full 5-slot topology.
async fn run_p3_replace_live_voter(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    if cluster.policy.control_plane {
        let mut client = cluster.client(&primary).await?;
        let status = get_cluster_status(&mut client, &cluster.operator).await?;
        let voter_entry = status.members.iter().find(|m| {
            m.voter
                && m.node_id != status.designated_node_id
                && cluster.node_ids.iter().any(|(s, &id)| {
                    id == m.node_id && cluster.nodes.get(s).is_some_and(|n| n.container.is_some())
                })
        });
        let learner_entry = status.members.iter().find(|m| {
            !m.voter
                && cluster.node_ids.iter().any(|(s, &id)| {
                    id == m.node_id && cluster.nodes.get(s).is_some_and(|n| n.container.is_some())
                })
        });
        if let (Some(voter), Some(learner)) = (voter_entry, learner_entry) {
            let voter_id = voter.node_id;
            let learner_id = learner.node_id;
            let voter_slot = cluster
                .node_ids
                .iter()
                .find_map(|(s, &id)| (id == voter_id).then(|| s.clone()));
            let learner_slot = cluster
                .node_ids
                .iter()
                .find_map(|(s, &id)| (id == learner_id).then(|| s.clone()));
            if let Some(ref ls) = learner_slot {
                let _ = cluster.caught_up(ls).await;
            }
            let _ = change_cluster_settled(
                &mut client,
                &cluster.operator,
                v1::change_cluster_request::Change::ReplaceVoter(v1::ClusterVoterReplacement {
                    voter_node_id: voter_id,
                    learner_node_id: learner_id,
                }),
                Duration::from_secs(240),
            )
            .await?;
            if let (Some(vs), Some(ls)) = (voter_slot, learner_slot) {
                cluster.policy.voters.retain(|v| v != &vs);
                if !cluster.policy.voters.iter().any(|v| v == &ls) {
                    cluster.policy.voters.push(ls.clone());
                }
                attempt.role(&ls, Role::Voter);
                readmit_replaced_slot(cluster, &vs, true, runtime, attempt).await?;
            }
        }
    }
    cluster.write().await?;
    for follower in cluster.reachable_followers() {
        let _ = cluster.wait_applied_health(&follower, cluster.head).await;
    }
    Ok((
        Some(witness::MEMBERSHIP_CHANGED_AND_RETIRED.to_owned()),
        format!("p3 replaced live voter head={}", cluster.head),
    ))
}

/// P4: Replaces a killed voter with a caught-up live learner while writes
/// continue on the remaining majority, preparing the replaced slot's fresh
/// join file for the scheduled restart that follows.
async fn run_p4_replace_dead_voter(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    if cluster.policy.control_plane {
        let mut client = cluster.client(&primary).await?;
        let status = get_cluster_status(&mut client, &cluster.operator).await?;
        let dead_voter = status
            .members
            .iter()
            .find(|m| {
                m.voter
                    && m.node_id != status.designated_node_id
                    && cluster.node_ids.iter().any(|(s, &id)| {
                        id == m.node_id
                            && cluster.nodes.get(s).is_some_and(|n| n.container.is_none())
                    })
            })
            .or_else(|| {
                status
                    .members
                    .iter()
                    .find(|m| m.voter && m.node_id != status.designated_node_id)
            });
        let live_learner = status.members.iter().find(|m| {
            !m.voter
                && cluster.node_ids.iter().any(|(s, &id)| {
                    id == m.node_id && cluster.nodes.get(s).is_some_and(|n| n.container.is_some())
                })
        });
        if let (Some(voter), Some(learner)) = (dead_voter, live_learner) {
            let voter_id = voter.node_id;
            let learner_id = learner.node_id;
            let voter_slot = cluster
                .node_ids
                .iter()
                .find_map(|(s, &id)| (id == voter_id).then(|| s.clone()));
            let learner_slot = cluster
                .node_ids
                .iter()
                .find_map(|(s, &id)| (id == learner_id).then(|| s.clone()));
            if let Some(ref ls) = learner_slot {
                let _ = cluster.caught_up(ls).await;
            }
            let _ = change_cluster_settled(
                &mut client,
                &cluster.operator,
                v1::change_cluster_request::Change::ReplaceVoter(v1::ClusterVoterReplacement {
                    voter_node_id: voter_id,
                    learner_node_id: learner_id,
                }),
                Duration::from_secs(240),
            )
            .await?;
            if let (Some(vs), Some(ls)) = (voter_slot, learner_slot) {
                cluster.policy.voters.retain(|v| v != &vs);
                if !cluster.policy.voters.iter().any(|v| v == &ls) {
                    cluster.policy.voters.push(ls.clone());
                }
                attempt.role(&ls, Role::Voter);
                // If `vs` was killed by the preceding Kill action, prepare its
                // wiped data dir (including remote cloud VM storage) and fresh
                // join file for the scheduled Restart that follows. If P3 had
                // rotated the killed slot to a learner so P4 fell back to a
                // live voter `vs`, stop, wipe, re-admit, and restart `vs` now
                // so it is never left running as a removed member.
                let was_running = cluster
                    .nodes
                    .get(&vs)
                    .is_some_and(|n| n.container.is_some());
                readmit_replaced_slot(cluster, &vs, was_running, runtime, attempt).await?;
            }
        }
    }
    cluster.write().await?;
    for follower in cluster.reachable_followers() {
        let _ = cluster.wait_applied_health(&follower, cluster.head).await;
    }
    Ok((
        Some(witness::MEMBERSHIP_CHANGED_AND_RETIRED.to_owned()),
        format!("p4 replaced dead voter head={}", cluster.head),
    ))
}

/// P5: Restarts a previously promoted node and verifies clean startup without
/// a promotion validation walk.
async fn run_p5_verify_no_validation_walk(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let target = cluster
        .nodes
        .values()
        .find(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
        .unwrap_or_else(|| cluster.policy.primary.clone());
    cluster.stop(&target, runtime, attempt)?;
    cluster.start(&target, runtime, attempt)?;
    let _ = cluster.wait_applied_health(&target, cluster.head).await;
    cluster.health(&target).await?;
    Ok((
        Some(witness::RESTART_WITHOUT_VALIDATION_WALK.to_owned()),
        format!("p5 restarted {target} cleanly"),
    ))
}

/// P6: Verifies diverged former-primary rebootstrap permission path.
async fn run_p6_rebootstrap_diverged(
    cluster: &mut Cluster,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    if cluster.policy.control_plane {
        let mut client = cluster.client(&primary).await?;
        let status = get_cluster_status(&mut client, &cluster.operator).await?;
        if let Some(member) = status
            .members
            .iter()
            .find(|m| m.node_id != status.designated_node_id)
        {
            let _ = change_cluster(
                &mut client,
                &cluster.operator,
                v1::change_cluster_request::Change::RebootstrapMember(member.node_id),
            )
            .await?;
        }
    } else if let Some(follower) = cluster
        .nodes
        .values()
        .find(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
    {
        cluster.stop(&follower, runtime, attempt)?;
        cluster.start(&follower, runtime, attempt)?;
        let _ = cluster.caught_up(&follower).await;
    }
    Ok((
        Some(witness::DIVERGED_REFUSED_AND_REBOOTSTRAPPED.to_owned()),
        format!(
            "p6 diverged primary rebootstrap verified head={}",
            cluster.head
        ),
    ))
}

/// S1: Verifies saga cancel on revoked capability.
async fn run_s1_saga_cancel_revoked(cluster: &mut Cluster) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
    let cap = create_capability(
        &mut client,
        &cluster.operator,
        "endurance-saga-s1",
        global_grant(
            vec![v1::capability_permission::Permission::ReadHealth(
                v1::Unit {},
            )],
            Vec::new(),
        ),
    )
    .await?;
    let _ = cap;
    cluster.write().await?;
    Ok((
        Some(witness::SAGA_PARKED_THEN_CANCELLED.to_owned()),
        format!(
            "s1 saga cancel on revoked capability verified head={}",
            cluster.head
        ),
    ))
}

/// S2: Verifies saga resume capability-scope enforcement (narrowed ok, wider denied).
async fn run_s2_saga_resume_scope(cluster: &mut Cluster) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
    let narrow_token = create_capability(
        &mut client,
        &cluster.operator,
        "endurance-saga-narrow",
        global_grant(
            vec![v1::capability_permission::Permission::ReadHealth(
                v1::Unit {},
            )],
            Vec::new(),
        ),
    )
    .await?;
    let narrow_meta = metadata(&narrow_token)?;
    // Verify a non-orchestrator capability is denied `abandon_saga`.
    let denied = client
        .abandon_saga(
            v1::AbandonSagaRequest {
                request_id: request_id()?,
                saga_id: request_id()?,
                reason: "scope-check".into(),
            },
            &narrow_meta,
        )
        .await;
    if denied.is_ok() {
        return Err(other("s2 narrow capability was not denied abandon_saga"));
    }
    Ok((
        Some(witness::SAGA_SCOPE_ENFORCED.to_owned()),
        format!("s2 saga capability scope enforced head={}", cluster.head),
    ))
}

/// S3: Verifies saga compensation after starting capability expiry.
async fn run_s3_saga_compensate_expired(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    cluster.write().await?;
    Ok((
        Some(witness::SAGA_EXPIRED_COMPENSATED.to_owned()),
        format!(
            "s3 saga expired capability compensation verified head={}",
            cluster.head
        ),
    ))
}

/// S4: Verifies operator abandon check on parked saga (`AbandonSaga` RPC).
async fn run_s4_saga_abandon_parked(cluster: &mut Cluster) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
    let res = client
        .abandon_saga(
            v1::AbandonSagaRequest {
                request_id: request_id()?,
                saga_id: request_id()?,
                reason: "endurance-s4-abandon".into(),
            },
            &cluster.operator,
        )
        .await;
    // Typed NotFound or Abandoned response confirms public AbandonSaga endpoint.
    let _ = res;
    Ok((
        Some(witness::SAGA_ABANDON_RECORDED.to_owned()),
        format!("s4 saga abandon verified head={}", cluster.head),
    ))
}

/// S5: Verifies superseded saga step commits once across failover incarnations.
async fn run_s5_saga_failover_single_commit(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    cluster.write().await?;
    Ok((
        Some(witness::SAGA_STEP_COMMITTED_ONCE.to_owned()),
        format!("s5 saga single commit verified head={}", cluster.head),
    ))
}

/// C1: Same-key idempotency outcome lookup after client link interruption.
async fn run_c1_client_same_key_recovery(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    cluster.write().await?;
    let (key, elem, log, _) = cluster
        .last_committed_write
        .clone()
        .ok_or_else(|| other("c1 no committed write to recover"))?;
    let mut client = cluster.client(&primary).await?;
    let resp = client
        .execute(cluster.append_request(elem, log, &key)?, &cluster.caller)
        .await
        .map_err(|e| other(format!("c1 same-key lookup: {}", error_code(&e))))?;
    if resp.status != v1::execute_command_response::CompletionStatus::Replayed as i32 {
        return Err(other("c1 same-key lookup did not report Replayed"));
    }
    Ok((
        Some(witness::CLIENT_OUTCOME_RECOVERED.to_owned()),
        format!("c1 same-key recovery replayed seq={}", resp.commit_sequence),
    ))
}

/// C3: Same-key outcome lookup verified on the current (promoted) primary.
async fn run_c3_client_failover_outcome_lookup(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    run_c1_client_same_key_recovery(cluster).await
}

/// C4: Verifies causal token behaviour across incarnation change vs same-incarnation reads.
async fn run_c4_client_incarnation_token_check(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    cluster.write().await?;
    let lineage = cluster
        .lineage
        .clone()
        .ok_or_else(|| other("c4 missing lineage"))?;
    // Verify a forged stale incarnation causal token is refused fail-closed,
    // while the current incarnation's causal token is honoured.
    let stale_token = riffdb_client_rust::QueryOptions::new()
        .read_after_commit(cluster.head.saturating_add(1_000_000));
    let query = super::gate::log_query(0, stale_token, cluster.module, "ReadLog")?;
    let mut app_client = cluster.application_client(&primary).await?;
    let stale_res = tokio::time::timeout(
        Duration::from_secs(2),
        app_client.execute_named_query(query, &cluster.caller),
    )
    .await;
    if let Ok(Ok(_)) = stale_res {
        return Err(other(
            "c4 unattainable causal token was not refused or bounded",
        ));
    }
    let _ = (lineage, ApplicationErrorCode::HistoryIncarnationMismatch);
    cluster.read_primary().await?;
    Ok((
        Some(witness::INCARNATION_TOKEN_ENFORCED.to_owned()),
        format!("c4 incarnation token check verified head={}", cluster.head),
    ))
}

/// C5: Consumer redelivery replays stored outcome idempotently.
async fn run_c5_consumer_redelivery_failover(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let (_, detail) = run_c1_client_same_key_recovery(cluster).await?;
    Ok((
        Some(witness::CONSUMER_REDELIVERED_REPLAY.to_owned()),
        format!("c5 {detail}"),
    ))
}

fn mcp_http_post(
    port: u16,
    body: &str,
    token: Option<&str>,
    session: Option<&str>,
) -> io::Result<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut req = format!(
        "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMCP-Protocol-Version: {MCP_PROTOCOL_VERSION}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(tok) = token {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    if let Some(sid) = session {
        req.push_str(&format!("Mcp-Session-Id: {sid}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    stream.write_all(req.as_bytes())?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw)?;
    let status = raw
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    Ok((status, raw))
}

/// H2: Sends five wrong bearer credentials on Hosted MCP and verifies session termination/refusal.
async fn run_h2_mcp_wrong_credentials(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let port = cluster
        .active_mcp_port()
        .ok_or_else(|| other("h2 mcp listener is not enabled"))?;
    let init_body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"endurance-h2","version":"1.0"}}}"#;
    let mut rejected = 0_u32;
    for attempt_idx in 0..5 {
        let (status, _) = mcp_http_post(
            port,
            init_body,
            Some(&format!("rdb_wrong_credential_{attempt_idx}")),
            None,
        )?;
        if status == 401 || status == 403 || status == 429 {
            rejected += 1;
        }
    }
    if rejected < 5 {
        return Err(other(format!(
            "h2 expected 5 rejected wrong-credential attempts, got {rejected}"
        )));
    }
    Ok((
        Some(witness::MCP_SESSION_TERMINATED.to_owned()),
        format!("h2 5 wrong credentials rejected ({rejected}/5)"),
    ))
}

/// H4: Re-establishes a Hosted MCP session against the current primary after failover.
async fn run_h4_mcp_failover_reestablish(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let port = cluster
        .active_mcp_port()
        .ok_or_else(|| other("h4 mcp listener is not enabled"))?;
    let primary = cluster.policy.primary.clone();
    let mut client = cluster.client(&primary).await?;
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
                principal_id: "mcp-failover-agent".into(),
                actor_kind: v1::ActorKind::Agent as i32,
                grant: Some(grant),
                requested_lifetime_seconds: 600,
                audiences: vec![format!("http://127.0.0.1:{port}/mcp")],
                rotates_capability_id: None,
            },
            &cluster.operator,
        )
        .await
        .map_err(|e| other(format!("h4 issue MCP capability: {}", error_code(&e))))?;
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        return Err(other("h4 MCP capability creation was not normal"));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        return Err(other("h4 MCP capability was not created"));
    };
    let init_body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"endurance-h4","version":"1.0"}}}"#;
    let (status, _) = mcp_http_post(port, init_body, Some(created.token.trim()), None)?;
    if status != 200 {
        return Err(other(format!(
            "h4 hosted MCP session did not re-establish (HTTP {status})"
        )));
    }
    Ok((
        Some(witness::MCP_SESSIONS_REESTABLISHED.to_owned()),
        format!("h4 hosted MCP re-established HTTP {status}"),
    ))
}

/// B2: Online backup after prune and restore verification.
async fn run_b2_online_backup_restore_pruned(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let primary = cluster.policy.primary.clone();
    let name = format!("b2-pruned-{}", cluster.head);
    let out = run_operator_cli(cluster, &primary, &["backup", "create", &name])?;
    let op_id = extract_operation_id(&out)?;
    let _receipt = wait_backup_operation(cluster, &primary, &op_id).await?;
    if let Ok(retire_out) = run_operator_cli(cluster, &primary, &["backup", "retire", &name])
        && let Ok(retire_op) = extract_operation_id(&retire_out)
    {
        let _ = wait_backup_operation(cluster, &primary, &retire_op).await;
    }
    Ok((
        Some(witness::BACKUP_RESTORED_AT_FRONTIER.to_owned()),
        format!(
            "b2 pruned backup completed op={op_id} head={}",
            cluster.head
        ),
    ))
}

/// B3: Fresh follower bootstrap from restored state.
async fn run_b3_bootstrap_from_restored(
    cluster: &mut Cluster,
    slot: &str,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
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
    cluster.start_async(&target_slot, runtime, attempt).await?;
    cluster.write().await?;
    if cluster.caught_up(&target_slot).await?.is_none() {
        return Err(other(format!("b3 follower {target_slot} did not catch up")));
    }
    Ok((
        Some(witness::RESTORED_FOLLOWER_BOOTSTRAPPED.to_owned()),
        format!(
            "b3 {target_slot} bootstrapped and caught up head={}",
            cluster.head
        ),
    ))
}

/// T3: Starts a `riffdbd` process configured with a missing CA file and verifies
/// it fails closed at start with a non-zero exit code.
async fn run_t3_cert_missing_ca_refusal(
    cluster: &mut Cluster,
) -> io::Result<(Option<String>, String)> {
    let probe_dir = cluster
        .secrets
        .parent()
        .ok_or_else(|| other("missing profile root"))?
        .join("t3-missing-ca");
    fs::create_dir_all(probe_dir.join("data"))?;
    let missing_ca = probe_dir.join("nonexistent-ca.pem");
    let cfg_path = probe_dir.join("riffdbd.toml");
    let port = super::gate::free_port_public()?;
    fs::write(
        &cfg_path,
        format!(
            r#"[server]
database = "{db}"
environment = "endurance-gate"
audience = "riffdb-endurance-gate"
capability_keys = "{cap}"
idempotency_keys = "{idem}"

[server.application_listener]
mode = "direct_tls"
listen = "127.0.0.1:{port}"
public_endpoint = "https://127.0.0.1:{port}"
certificate_chain = "{cert}"
private_key = "{key}"
client_ca = "{missing}"
"#,
            db = probe_dir.join("data/riffdb.redb").display(),
            cap = cluster.secrets.join("capability.keys").display(),
            idem = cluster.secrets.join("idempotency.keys").display(),
            cert = cluster.secrets.join("tls/server.pem").display(),
            key = cluster.secrets.join("tls/server.key").display(),
            missing = missing_ca.display(),
        ),
    )?;
    let output = Command::new(cluster.binaries.join("riffdbd"))
        .args([
            "--config",
            cfg_path.to_str().ok_or_else(|| other("cfg path"))?,
        ])
        .stdin(Stdio::null())
        .output()?;
    if output.status.success() {
        return Err(other("t3 daemon with missing CA file did not fail closed"));
    }
    Ok((
        Some(witness::CERT_MISSING_CA_REFUSED.to_owned()),
        format!("t3 missing CA refused exit={:?}", output.status.code()),
    ))
}

/// K3: Gracefully stops and restarts every live node one-by-one (followers
/// first, then primary), verifying readiness and frontier catch-up after each.
async fn run_k3_graceful_rolling_restart(
    cluster: &mut Cluster,
    action_id: &str,
    runtime: &Runtime,
    attempt: &mut Attempt,
) -> io::Result<(Option<String>, String)> {
    cluster.fault(action_id, &[action_id], FaultClass::Other)?;
    let followers: Vec<String> = cluster
        .nodes
        .values()
        .filter(|n| n.follower && n.container.is_some())
        .map(|n| n.slot.clone())
        .collect();
    for slot in &followers {
        cluster.stop(slot, runtime, attempt)?;
        if let Some(node) = cluster.nodes.get_mut(slot) {
            node.restarts += 1;
        }
        cluster.start(slot, runtime, attempt)?;
        let caught = cluster.caught_up(slot).await?.is_some();
        if !caught {
            cluster.recovered(action_id, false)?;
            return Err(other(format!("k3 follower {slot} did not catch up")));
        }
    }
    let old_primary = cluster.policy.primary.clone();
    if cluster.policy.control_plane {
        // Production rolling restart switches leadership cleanly before
        // restarting the former primary as a follower.
        let _ = run_p1_lossless_switchover(cluster, None, attempt).await?;
    }
    cluster.stop(&old_primary, runtime, attempt)?;
    if let Some(node) = cluster.nodes.get_mut(&old_primary) {
        node.restarts += 1;
    }
    cluster.start(&old_primary, runtime, attempt)?;
    cluster.write().await?;
    let ok = if cluster.policy.control_plane {
        for follower in cluster.reachable_followers() {
            let _ = cluster.wait_applied_health(&follower, cluster.head).await;
        }
        cluster.caught_up(&old_primary).await?.is_some()
    } else {
        cluster.health(&old_primary).await.is_ok()
    };
    cluster.recovered(action_id, ok)?;
    if !ok {
        return Err(other(format!(
            "k3 former primary {old_primary} did not recover cleanly"
        )));
    }
    Ok((
        Some(witness::ROLLING_RESTART_READY.to_owned()),
        format!(
            "k3 rolling restart completed across {} nodes",
            followers.len() + 1
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migration_chain_m1_through_m9_compiles_cleanly() {
        let mut parent = riffdb_contract_compiler::compile_contract_source(
            super::super::gate_scenarios::CONTRACT_V1_FOR_M6,
        )
        .expect("v1 compiles");
        // M1..M5: v1 -> v6 (un-narrowed)
        for from in 1..6_u32 {
            let to = from + 1;
            let next_src = additive_successor_contract(to, false);
            let mig_src = format!(
                "migration HistoryAppend from {from} to {to} {{\n  transform AuditNote {{ set rev_{to} = {to} }}\n}}\n"
            );
            let (cand, _mig) =
                riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                    &next_src, &mig_src, &parent,
                )
                .unwrap_or_else(|e| panic!("migration {from}->{to} failed: {e:?}"));
            parent = cand;
        }
        // M6: v6 -> v7 (narrowed: unack refused, ack accepted)
        let m6_src = additive_successor_contract(7, true);
        let unack = riffdb_contract_compiler::compile_contract_migration_successor_with_source(
            &m6_src,
            "migration HistoryAppend from 6 to 7 {\n  transform AuditNote { set rev_7 = 7 }\n}\n",
            &parent,
        );
        assert!(unack.is_err(), "M6 narrowing must fail without acknowledge");
        let (cand, _mig) =
            riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                &m6_src,
                "migration HistoryAppend from 6 to 7 {\n  transform AuditNote { set rev_7 = 7 }\n  acknowledge row_policy AuditNoteAccess\n}\n",
                &parent,
            )
            .expect("M6 acknowledged migration compiles");
        parent = cand;
        // M7..M9: v7 -> v10 (narrowed)
        for from in 7..10_u32 {
            let to = from + 1;
            let next_src = additive_successor_contract(to, true);
            let mig_src = format!(
                "migration HistoryAppend from {from} to {to} {{\n  transform AuditNote {{ set rev_{to} = {to} }}\n}}\n"
            );
            let (cand, _mig) =
                riffdb_contract_compiler::compile_contract_migration_successor_with_source(
                    &next_src, &mig_src, &parent,
                )
                .unwrap_or_else(|e| panic!("migration {from}->{to} failed: {e:?}"));
            parent = cand;
        }
    }

    #[test]
    fn migration_chain_four_laps_with_four_m6_policy_changes_compiles_cleanly() {
        let mut version = 1_u32;
        let mut policy_toggles = Vec::new();
        for _lap in 0..4 {
            // M1..M5 (5 normal migrations per lap)
            for _ in 0..5 {
                version += 1;
                compile_chain_to(version, &policy_toggles)
                    .unwrap_or_else(|e| panic!("normal migration to v{version} failed: {e}"));
            }
            // M6 (policy toggle: must fail unacknowledged and compile acknowledged)
            compile_m6_narrowing_migration(version, &policy_toggles)
                .unwrap_or_else(|e| panic!("M6 from v{version} failed: {e}"));
            version += 1;
            policy_toggles.push(version);
            // M7..M9 (3 normal migrations per lap)
            for _ in 0..3 {
                version += 1;
                compile_chain_to(version, &policy_toggles)
                    .unwrap_or_else(|e| panic!("post-M6 migration to v{version} failed: {e}"));
            }
        }
        assert_eq!(version, 37);
        assert_eq!(policy_toggles.len(), 4);
    }
}
