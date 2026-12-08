// req: EVL-007, EVL-009, MIG-015, GEN-005
#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! End-to-end multi-version application coexistence proof (`WP-936`, `ADR-0351`).
//!
//! Exercises concurrent `v1`, `v2`, `v3`, and `v4` clients over real `riffdbd`
//! (`Standard` / `CoordinatorDurability::Group`), verified-TLS gRPC
//! (`StableApplicationClient` and `RiffDbClient`), and the `riffdb` CLI across:
//! 1. Gate A required-field `.riffm` transforms (`ForwardEntityShimV1` /
//!    `ForwardCommandShimV1`), active `v2` invariant & unique-constraint
//!    validation on shimmed `v1` writes, unknown `v2` field preservation across
//!    `v1` mutates, `v1` transport batches, live-query rebinding across cutover,
//!    `v1` reactive event consumers reading `v2` events, and in-flight `v1`
//!    durable sagas completing across Gate A cutover.
//! 2. Gate B symbolic renames (`entity`, `field`, `variant`, `command`, `event`,
//!    `outcome`) preserving `StableIdentity`, including bidirectional
//!    cross-version idempotency replay and outcome projection (`v2 <-> v3`).
//! 3. Manual operator `riffdb contract retire-before <version>` saga gating,
//!    immediate cache invalidation + predecessor fencing (`RDB-CONTRACT-0101`),
//!    historical `ResolveCommandOutcome` availability (`MIG-015`), and startup
//!    audit reciprocity across clean `riffdbd` restart.
//! 4. Destructive Gate B/C step (`retire field`) automatic `v_floor = v_active`
//!    advancement and `[breaking_client_cutover]` disclosure in `migrate plan`
//!    and `push --migrate`.
//!
//! The saga resume and cancel authority rules run in their own binary,
//! `saga_authority_boundary`, against the same fixtures.

#[allow(dead_code)]
#[path = "../public_guarantees/support.rs"]
mod support;

// The saga authority scenarios that drive most of the barrier run in
// `saga_authority_boundary`; this binary uses only its hold and its deferral.
#[allow(dead_code)]
#[path = "support/saga_step_barrier.rs"]
mod saga_step_barrier;

#[allow(dead_code)]
mod coexistence_fixture;
mod saga_namespace_boundary;

use std::collections::BTreeMap;
use std::fs;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationLiveQueryUpdate, ApplicationRecord,
    ApplicationValue, AttemptBudget, ClientSagaDisposition, ClientSagaStatus, EventConsumerOptions,
    IdempotentCommand, RiffDbClient, v1,
};
use riffdb_errors::PublicErrorKind;
use serde_json::Value;
use tokio::time::timeout;

use coexistence_fixture::*;
use saga_step_barrier::SagaStepBarrier;
use support::{
    CommitProfile, ServerOptions, TestResult, TestWorkspace, app_uuid, execute_grpc_command,
    execute_grpc_query, require_cli_success, run_cli, uuid_str,
};

fn main() -> ExitCode {
    if std::env::var_os(support::SERVER_CHILD_ENV).is_some() {
        saga_step_barrier::install_saga_step_barrier_from_environment();
        return riffdb_server::riffdbd_main();
    }
    if std::env::var_os(support::CLI_CHILD_ENV).is_some() {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(_) => return ExitCode::FAILURE,
        };
        return runtime.block_on(riffdb_cli::run());
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("multi_version_coexistence runtime init failed: {error}");
            return ExitCode::FAILURE;
        }
    };

    let started = Instant::now();
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(180));
        eprintln!("multi_version_coexistence watchdog fired after 180s");
        std::process::exit(1);
    });
    match runtime.block_on(async {
        timeout(Duration::from_secs(170), run_multi_version_coexistence())
            .await
            .map_err(|_| -> Box<dyn std::error::Error + Send + Sync> {
                "multi_version_coexistence timed out after 170s".into()
            })?
    }) {
        Ok(()) => {
            eprintln!(
                "[multi_version_coexistence] all coexistence scenarios passed ({:.2?})",
                started.elapsed()
            );
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("multi_version_coexistence failed: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn account_balance(
    client: &mut riffdb_client_rust::StableApplicationClient,
    metadata: &riffdb_client_rust::CallMetadata,
    app: &VersionArtifacts,
    organization: u32,
    account: u32,
) -> TestResult<i64> {
    let result = execute_grpc_query(
        client,
        metadata,
        app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(organization)),
                ("account_id".to_owned(), app_uuid(account)),
            ]),
            None,
        )?,
    )
    .await?;
    match result.fields["account"]
        .records
        .first()
        .and_then(|record| record.fields.get("balance"))
    {
        Some(ApplicationValue::I64(balance)) => Ok(*balance),
        other => Err(format!("account {organization}/{account} balance missing: {other:?}").into()),
    }
}

/// `ADR-0409` Amendment 1 decisions 2, 3 and 5: once v2 is active, a saga
/// started under v1 is read, awaited, cancelled and resumed by identity, with
/// no expected contract version, through a client of each given version.
/// Every result names the identity its start returned (v1 and the v1 plan
/// hash), in the response and in the view, never the active bundle's.
///
/// Decision 2: a caller authorized for both saga names receives invalid input
/// when it addresses a visible instance under the other name.
// req: DRV-001, GEN-005
async fn by_identity_saga_operations_answer_with_the_start_identity(
    clients: Vec<(
        &str,
        &mut riffdb_client_rust::StableApplicationClient,
        &riffdb_client_rust::CallMetadata,
    )>,
    saga_id: &str,
    started: &riffdb_client_rust::ApplicationCommandResult,
) -> TestResult<()> {
    assert_eq!(
        started.contract_version, 1,
        "a v1-pinned saga start names version 1 while v2 is active"
    );
    let start_plan_hash: String = started
        .plan_hash
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    for (facade, client, metadata) in clients {
        for operation in ["get", "await", "cancel", "resume"] {
            let mut misnamed = BTreeMap::from([
                (
                    "__saga_op".to_owned(),
                    ApplicationValue::String(operation.to_owned()),
                ),
                (
                    "saga_id".to_owned(),
                    ApplicationValue::String(saga_id.to_owned()),
                ),
            ]);
            if operation == "await" {
                misnamed.insert("__await_millis".to_owned(), ApplicationValue::U64(0));
            }
            let command = ApplicationCommand::new(NAME_PROBE_SAGA.to_owned(), None, misnamed)?;
            let refusal = execute_grpc_command(client, metadata, command, 3)
                .await
                .expect_err("a by-identity operation under another saga's name must be refused");
            assert_eq!(
                refusal.semantic_error().map(|error| error.code()),
                Some(riffdb_client_rust::ApplicationErrorCode::InputInvalid),
                "{facade} {operation} under {NAME_PROBE_SAGA} must be invalid input: {refusal:?}"
            );

            let mut input = BTreeMap::from([
                (
                    "__saga_op".to_owned(),
                    ApplicationValue::String(operation.to_owned()),
                ),
                (
                    "saga_id".to_owned(),
                    ApplicationValue::String(saga_id.to_owned()),
                ),
            ]);
            if operation == "await" {
                input.insert("__await_millis".to_owned(), ApplicationValue::U64(0));
            }
            let command = ApplicationCommand::new("CrossOrgCredit".to_owned(), None, input)?;
            let result = execute_grpc_command(client, metadata, command, 3).await?;
            assert_eq!(
                (result.contract_version, result.plan_hash),
                (started.contract_version, started.plan_hash),
                "{facade} {operation} must answer with the instance's start identity"
            );
            assert_eq!(
                (
                    outcome_field(&result, "contract_version"),
                    outcome_field(&result, "plan_hash"),
                ),
                (
                    Some(&ApplicationValue::U64(1)),
                    Some(&ApplicationValue::String(start_plan_hash.clone())),
                ),
                "{facade} {operation} view must carry the instance's identity as data"
            );
        }
    }
    Ok(())
}

/// A second compiled saga, staged in every version, under whose name a
/// by-identity operation on a `CrossOrgCredit` instance is sent to prove the
/// name check (`ADR-0409` Amendment 1 decision 2).
const NAME_PROBE_SAGA: &str = "CreditOnce";

fn with_name_probe_saga(contract: &str, command: &str, outcome: &str) -> String {
    contract.replacen(
        "  saga CrossOrgCredit {",
        &format!(
            "  saga {NAME_PROBE_SAGA} {{
    partition_by org_a
    input request_id: string<128>
    input saga_id: uuid
    input org_a: uuid
    input account_a: uuid
    input req_a: string<128>
    input delta_a: i64
    idempotency_key request_id
    execution_role OrderOrchestrator

    step credit_a {{
      command {command}(req_a, org_a, account_a, delta_a)
      on {outcome} (effectful) => complete CreditedOnce {{}}
      on AccountMissing (no_effect) => abort MissingAccount {{}}
    }}
  }}

  saga CrossOrgCredit {{"
        ),
        1,
    )
}

// req: SGC-001
/// `ADR-0378` obligation `blocked-saga-terminates`, and on a catalog V3 store
/// `SGC-001` (`ADR-0381`).
///
/// `scope_blocked` sagas are parked on a step their live, org_a-scoped
/// capability can never be authorized for, with step 1 committed; each owner
/// cancels its own. `revoked` is parked the same way because its capability
/// was revoked; its successor in the starter lineage cancels it. On a catalog V2
/// store cancel rebinds the saga to that no-wider capability; on a catalog V3
/// store cancel changes no authority and the compensation runs under the
/// revoked capability pinned on step 1. One cancel each drops the blocked
/// step. The sagas then terminate without ever running the dropped step, and
/// `retire-before` stops refusing.
#[allow(clippy::too_many_arguments)]
async fn a_blocked_authority_saga_terminates_after_cancel_and_unblocks_retire_before(
    ws: &TestWorkspace,
    sagas: &mut RiffDbClient,
    reader: &mut riffdb_client_rust::StableApplicationClient,
    reader_metadata: &riffdb_client_rust::CallMetadata,
    reader_app: &VersionArtifacts,
    scope_blocked: &[(&String, &riffdb_client_rust::CallMetadata, i64)],
    revoked: (&String, &riffdb_client_rust::CallMetadata, i64),
    (org_a, org_b): (u32, u32),
) -> TestResult<()> {
    let budget = || AttemptBudget::new(3).expect("nonzero budget");
    let retire_before = || {
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "contract".into(),
                "retire-before".into(),
                "2".into(),
            ],
            Some(&ws.app_dir),
        )
    };
    let balance_a = account_balance(reader, reader_metadata, reader_app, org_a, 1).await?;
    let balance_b = account_balance(reader, reader_metadata, reader_app, org_b, 2).await?;

    let mut compensated = 0_i64;
    for (saga_id, owner, delta_a) in scope_blocked {
        let cancelled = sagas
            .cancel_saga(saga_id, budget(), owner)
            .await?
            .ok_or("cancelled v1 saga not found")?;
        assert!(cancelled.cancel_requested);
        assert_eq!(
            (cancelled.status, cancelled.step_count),
            (ClientSagaStatus::Compensating, 1),
            "one cancel must drop the scope-blocked step of v1 saga {saga_id}: {cancelled:?}"
        );
        assert!(
            !retire_before()?.status.success(),
            "retire-before 2 must keep refusing while a v1 saga is still non-terminal"
        );
        let terminal = sagas
            .await_saga(saga_id, Duration::from_secs(10), budget(), owner)
            .await?
            .ok_or("awaited cancelled v1 saga not found")?;
        assert_eq!(
            (terminal.status, terminal.step_count),
            (ClientSagaStatus::Compensated, 2),
            "cancelled v1 saga {saga_id} must compensate step 1 and terminate: {terminal:?}"
        );
        compensated += delta_a;
    }
    assert!(
        !retire_before()?.status.success(),
        "retire-before 2 must refuse while the revoked-capability v1 saga is BlockedAuthority"
    );

    // The saga's successor in the starter lineage cancels it. Compensation
    // uses the authority pinned to the committed step.
    let (revoked_saga_id, renewed, revoked_delta_a) = revoked;
    let cancelled = sagas
        .cancel_saga(revoked_saga_id, budget(), renewed)
        .await?
        .ok_or("revoked v1 saga not found on cancel")?;
    assert!(cancelled.cancel_requested);
    assert_eq!(
        (cancelled.status, cancelled.step_count),
        (ClientSagaStatus::Compensating, 1),
        "one cancel must drop the blocked step of the revoked-capability saga: {cancelled:?}"
    );
    let terminal = sagas
        .await_saga(revoked_saga_id, Duration::from_secs(10), budget(), renewed)
        .await?
        .ok_or("awaited revoked v1 saga not found")?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "a saga whose capability is revoked must terminate through one cancel: {terminal:?}"
    );
    compensated += revoked_delta_a;

    // Each compensation credits org_a by the step's delta once more; no
    // dropped step ever ran.
    assert_eq!(
        account_balance(reader, reader_metadata, reader_app, org_a, 1).await?,
        balance_a + compensated
    );
    assert_eq!(
        account_balance(reader, reader_metadata, reader_app, org_b, 2).await?,
        balance_b,
        "a dropped step must never reach org_b"
    );
    require_cli_success(
        retire_before()?,
        "contract retire-before 2 once every v1 saga is terminal",
    )?;
    Ok(())
}

async fn run_multi_version_coexistence() -> TestResult<()> {
    // A scope-blocked v1 saga cannot be resumed by a wider capability, and it
    // keeps `retire-before` refused until a cancel drops its pending step and
    // it terminates (`ADR-0378`). Those proofs end by retiring v1, so they run
    // in their own database; the full version lifecycle runs in a second one.
    saga_namespace_boundary::saga_namespace_principal_is_refused_at_capability_creation_and_authentication()
        .await?;
    eprintln!("[multi_version_coexistence] saga principal namespace scenarios passed");
    let blocked = TestWorkspace::new("coex-blocked")?;
    run_multi_version_coexistence_in(&blocked, true).await?;
    let ws = TestWorkspace::new("coex")?;
    run_multi_version_coexistence_in(&ws, false).await
}

async fn run_multi_version_coexistence_in(
    ws: &TestWorkspace,
    with_blocked_sagas: bool,
) -> TestResult<()> {
    let server_opts = ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    };
    let saga_barrier = SagaStepBarrier::create(saga_step_barrier_dir(ws))?;
    let mut server = spawn_coexistence_server(ws, &server_opts)?;
    bootstrap_migration_operator(ws)?;

    let org_a = 100_u32;
    let org_b = 200_u32;

    // =========================================================================
    // SCENARIO 1: Deploy v1, open live query & consumer, pause in-flight saga,
    //             then apply Gate A migration (v1 -> v2) and prove coexistence!
    // =========================================================================
    stage_application_files(
        ws,
        1,
        &with_name_probe_saga(V1_CONTRACT, "CreditAccount", "Credited"),
        QUERY_GET_V1,
        QUERY_LIST_V1,
        REACTIVE_V1,
        &[
            "OpenAccount",
            "CreditAccount",
            "CrossOrgCredit",
            NAME_PROBE_SAGA,
        ],
        None,
    )?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "deploy".into(),
                "riffdb.application.json".into(),
                "--lock".into(),
                "riffdb.application.lock.json".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "deploy v1",
    )?;
    let v1_app = read_locked_artifacts_and_bind_role(ws, 1)?;
    let (mut grpc_v1, meta_v1) = ws.connect_app_client(&v1_app.credential_path).await?;

    // Seed org_a/acc_1 and org_b/acc_2 under v1.
    let v1_open_a1 = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v1-open-a1".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("balance".to_owned(), ApplicationValue::I64(100)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Alpha".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(v1_open_a1.outcome.as_deref(), Some("Opened"));

    let v1_open_b2 = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v1-open-b2".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_b)),
                ("account_id".to_owned(), app_uuid(2)),
                ("balance".to_owned(), ApplicationValue::I64(200)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Beta".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(v1_open_b2.outcome.as_deref(), Some("Opened"));

    // Verify v1 live query initial snapshot before offline Gate A migration, then release
    // the generation lease so offline `migrate up` (pre-WP-938) can drain cleanly.
    let v1_watch_op = v1_app.build_watch_operation(org_a)?;
    let mut v1_live_stream = grpc_v1
        .watch_named_query(&v1_watch_op, None, &meta_v1)
        .await?;
    let initial_live = timeout(LIVE_STREAM_TIMEOUT, v1_live_stream.message())
        .await?
        .map_err(|err| format!("v1 initial live message failed: {err:?}"))?
        .ok_or("v1 live stream closed before initial snapshot")?;
    match initial_live {
        ApplicationLiveQueryUpdate::Snapshot { result, .. } => {
            assert_eq!(result.outcome, "Found");
            assert_eq!(result.fields["accounts"].records.len(), 1);
        }
        other => return Err(format!("expected initial Snapshot, got {other:?}").into()),
    }
    drop(v1_live_stream);

    // Start an in-flight v1 saga using an org_a-only capability so Step 1 commits on org_a
    // and Step 2 deterministically pauses in `BlockedAuthority` on org_b!
    let v1_bundle_bytes = fs::read(ws.app_dir.join("generated/riffdb.contract.bundle"))?;
    let v1_bundle = riffdb_contract_ir::ContractBundle::decode(&v1_bundle_bytes)?;
    let aggregate_type_id = v1_bundle
        .schema()
        .aggregates()
        .first()
        .ok_or("missing Accounts aggregate in v1 bundle")?
        .id();
    let credit_stable_id = v1_bundle
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "CreditAccount")
        .ok_or("missing CreditAccount in v1 bundle")?
        .command_id()
        .get();
    let mut raw_client = RiffDbClient::connect_verified_tls(&ws.tls_config()?).await?;
    let mut blocked_apps = None;
    let mut blocked = None;
    if with_blocked_sagas {
        let org_a_saga_cred = create_org_scoped_saga_credential(
            ws,
            aggregate_type_id,
            uuid_bytes_for(org_a),
            credit_stable_id,
            "saga-org-a-only",
            "org-a-saga",
            None,
        )?;
        let (_saga_restricted_app, meta_org_a_only) =
            ws.connect_app_client(&org_a_saga_cred).await?;
        // F-76 (Pass-5 Decision 1): also create a separate org_a-scoped capability that shares
        // the unscoped role's `principal_id` ("coex-app-service") to prove that matching
        // `principal_id` alone never lets a wider capability replace `retained_authority`.
        let same_principal_org_a_cred = create_org_scoped_saga_credential(
            ws,
            aggregate_type_id,
            uuid_bytes_for(org_a),
            credit_stable_id,
            "coex-app-service",
            "org-a-saga-same-principal",
            None,
        )?;
        let (_saga_same_principal_app, meta_same_principal_org_a_only) =
            ws.connect_app_client(&same_principal_org_a_cred).await?;

        let paused_saga_id = uuid_str(501);
        let started_paused_saga = raw_client
            .start_saga(
                "CrossOrgCredit",
                Some(&paused_saga_id),
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::String("saga-paused-v1".to_owned()),
                    ),
                    ("org_a".to_owned(), app_uuid(org_a)),
                    ("account_a".to_owned(), app_uuid(1)),
                    (
                        "req_a".to_owned(),
                        ApplicationValue::String("saga-step-a-1".to_owned()),
                    ),
                    ("delta_a".to_owned(), ApplicationValue::I64(25)),
                    ("org_b".to_owned(), app_uuid(org_b)),
                    ("account_b".to_owned(), app_uuid(2)),
                    (
                        "req_b".to_owned(),
                        ApplicationValue::String("saga-step-b-1".to_owned()),
                    ),
                    ("delta_b".to_owned(), ApplicationValue::I64(35)),
                ]),
                Some(Duration::from_secs(5)),
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_org_a_only,
            )
            .await?;
        assert_eq!(
            started_paused_saga.disposition,
            ClientSagaDisposition::Admitted
        );
        assert_eq!(
            started_paused_saga.instance.status,
            ClientSagaStatus::BlockedAuthority,
            "v1 saga must deterministically pause in BlockedAuthority on step 2 (org_b)"
        );
        assert_eq!(started_paused_saga.instance.step_count, 1);

        let same_principal_paused_saga_id = uuid_str(503);
        let started_same_principal_saga = raw_client
            .start_saga(
                "CrossOrgCredit",
                Some(&same_principal_paused_saga_id),
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::String("saga-paused-same-principal-v1".to_owned()),
                    ),
                    ("org_a".to_owned(), app_uuid(org_a)),
                    ("account_a".to_owned(), app_uuid(1)),
                    (
                        "req_a".to_owned(),
                        ApplicationValue::String("saga-step-a-same-principal-1".to_owned()),
                    ),
                    ("delta_a".to_owned(), ApplicationValue::I64(5)),
                    ("org_b".to_owned(), app_uuid(org_b)),
                    ("account_b".to_owned(), app_uuid(2)),
                    (
                        "req_b".to_owned(),
                        ApplicationValue::String("saga-step-b-same-principal-1".to_owned()),
                    ),
                    ("delta_b".to_owned(), ApplicationValue::I64(45)),
                ]),
                Some(Duration::from_secs(5)),
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_same_principal_org_a_only,
            )
            .await?;
        assert_eq!(
            started_same_principal_saga.disposition,
            ClientSagaDisposition::Admitted
        );
        assert_eq!(
            started_same_principal_saga.instance.status,
            ClientSagaStatus::BlockedAuthority,
            "same-principal org_a-scoped v1 saga must pause in BlockedAuthority on step 2 (org_b)"
        );
        assert_eq!(started_same_principal_saga.instance.step_count, 1);
        // A third v1 saga whose capability is gone for good: it is revoked
        // while step 2 is held, after step 1 committed, so the saga parks
        // owing a compensation its own capability can never authorize.
        let revoked_capability_id = uuid_str(9_101);
        let revoked_saga_cred = create_org_scoped_saga_credential(
            ws,
            aggregate_type_id,
            uuid_bytes_for(org_a),
            credit_stable_id,
            "saga-revoked-owner",
            "org-a-saga-revoked",
            Some(&revoked_capability_id),
        )?;
        let (_saga_revoked_app, meta_revoked) = ws.connect_app_client(&revoked_saga_cred).await?;
        let revoked_saga_id = uuid_str(504);
        saga_barrier.hold_forward_step(&revoked_saga_id, 1);
        let started_revoked_saga = raw_client
            .start_saga(
                "CrossOrgCredit",
                Some(&revoked_saga_id),
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::String("saga-revoked-v1".to_owned()),
                    ),
                    ("org_a".to_owned(), app_uuid(org_a)),
                    ("account_a".to_owned(), app_uuid(1)),
                    (
                        "req_a".to_owned(),
                        ApplicationValue::String("saga-step-a-revoked-1".to_owned()),
                    ),
                    ("delta_a".to_owned(), ApplicationValue::I64(55)),
                    ("org_b".to_owned(), app_uuid(org_b)),
                    ("account_b".to_owned(), app_uuid(2)),
                    (
                        "req_b".to_owned(),
                        ApplicationValue::String("saga-step-b-revoked-1".to_owned()),
                    ),
                    ("delta_b".to_owned(), ApplicationValue::I64(65)),
                ]),
                None,
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_revoked,
            )
            .await?;
        assert_eq!(
            started_revoked_saga.disposition,
            ClientSagaDisposition::Admitted
        );
        saga_barrier
            .wait_forward_step_held(&revoked_saga_id, 1)
            .await?;
        let revoked_renewed_cred = ws.root().join("org-a-saga-revoked-successor.credential");
        require_cli_success(
            run_cli(
                [
                    "--config".into(),
                    ws.operator_config_path.clone().into_os_string(),
                    "capability".into(),
                    "rotate".into(),
                    revoked_capability_id.into(),
                    "--inventory-file".into(),
                    ws.root()
                        .join("org-a-saga-revoked.credential.inventory.json")
                        .into_os_string(),
                    "--request".into(),
                    ws.root()
                        .join("org-a-saga-revoked-cap.json")
                        .into_os_string(),
                    "--ttl-ms".into(),
                    "3600000".into(),
                    "--credential-output".into(),
                    revoked_renewed_cred.clone().into_os_string(),
                    "--revoke-old".into(),
                ],
                None,
            )?,
            "rotate and revoke the v1 saga owner's capability",
        )?;
        let (_saga_revoked_renewed_app, meta_revoked_renewed) =
            ws.connect_app_client(&revoked_renewed_cred).await?;
        saga_barrier.release_forward_step(&revoked_saga_id, 1);
        let revoked_parked = raw_client
            .await_saga(
                &revoked_saga_id,
                Duration::from_secs(10),
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_v1,
            )
            .await?
            .ok_or("revoked v1 saga not found")?;
        assert_eq!(
            (revoked_parked.status, revoked_parked.step_count),
            (ClientSagaStatus::BlockedAuthority, 1),
            "step 2 must be denied under the revoked capability: {revoked_parked:?}"
        );
        blocked_apps = Some((
            _saga_restricted_app,
            _saga_same_principal_app,
            _saga_revoked_app,
            _saga_revoked_renewed_app,
        ));
        blocked = Some((
            paused_saga_id,
            same_principal_paused_saga_id,
            meta_org_a_only,
            meta_same_principal_org_a_only,
            revoked_saga_id,
            meta_revoked_renewed,
        ));
    }

    // An in-flight v1 saga for the full-lifecycle run: step 1 (`org_a`) commits
    // under v1, and every executor stops between the steps, with step 2's
    // (`org_b`) v1 invocation persisted and pending, until the deferral is
    // released. The executor's pass, and its writer turn, end at the deferral,
    // as when a saga worker stops between two steps, so the cutover drains
    // and lands while the saga is in flight.
    let in_flight_saga_id = uuid_str(501);
    if !with_blocked_sagas {
        saga_barrier.defer_forward_step(&in_flight_saga_id, 1);
        let started_in_flight = raw_client
            .start_saga(
                "CrossOrgCredit",
                Some(&in_flight_saga_id),
                BTreeMap::from([
                    (
                        "request_id".to_owned(),
                        ApplicationValue::String("saga-in-flight-v1".to_owned()),
                    ),
                    ("org_a".to_owned(), app_uuid(org_a)),
                    ("account_a".to_owned(), app_uuid(1)),
                    (
                        "req_a".to_owned(),
                        ApplicationValue::String("saga-in-flight-step-a".to_owned()),
                    ),
                    ("delta_a".to_owned(), ApplicationValue::I64(25)),
                    ("org_b".to_owned(), app_uuid(org_b)),
                    ("account_b".to_owned(), app_uuid(2)),
                    (
                        "req_b".to_owned(),
                        ApplicationValue::String("saga-in-flight-step-b".to_owned()),
                    ),
                    ("delta_b".to_owned(), ApplicationValue::I64(35)),
                ]),
                None,
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_v1,
            )
            .await?;
        assert_eq!(
            started_in_flight.disposition,
            ClientSagaDisposition::Admitted
        );
        saga_barrier
            .wait_forward_step_deferred(&in_flight_saga_id, 1)
            .await?;
        let held = raw_client
            .get_saga(
                &in_flight_saga_id,
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_v1,
            )
            .await?
            .ok_or("in-flight v1 saga not found before cutover")?;
        assert_eq!(held.status, ClientSagaStatus::RunningForward);
        assert_eq!(
            held.step_count, 1,
            "step 1 must have committed under v1 before the cutover: {held:?}"
        );
        assert_eq!(held.current_step_index, 1);
    }

    // Stage v2 (Gate A required-field transform + optional command input/write + v2 invariant + v2 unique)
    stage_application_files(
        ws,
        2,
        &with_name_probe_saga(V2_CONTRACT, "CreditAccount", "Credited"),
        QUERY_GET_V2,
        QUERY_LIST_V1,
        REACTIVE_V2,
        &[
            "OpenAccount",
            "CreditAccount",
            "CrossOrgCredit",
            NAME_PROBE_SAGA,
        ],
        Some(("v1-to-v2", V1_TO_V2_MIGRATION)),
    )?;

    // Verify `riffdb migrate plan` reports `preserves_serving_floor: true` and NO breaking cutover!
    let plan_v2_out = require_cli_success(
        run_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "plan".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "migrate plan v1->v2",
    )?;
    let plan_v2_json = parse_cli_json(&plan_v2_out.stdout, "migrate plan v1->v2")?;
    let plan_v2_result = &plan_v2_json["result"];
    assert_eq!(
        plan_v2_result["breaking_client_cutover"],
        Value::Bool(false)
    );
    assert!(plan_v2_result.get("client_cutover_notice").is_none());
    assert_eq!(
        plan_v2_result["supported_parents"][0]["preserves_serving_floor"],
        Value::Bool(true)
    );

    // Drop idle gRPC channels before single-database offline `migrate up` (`WP-938` makes
    // migrations online without `transport.drain_after_signal()`), then reconnect immediately.
    drop(grpc_v1);
    drop(raw_client);
    drop(blocked_apps);

    // Run `riffdb migrate up` and deploy v2 query/reactive modules!
    let up_v2_out = require_cli_success(
        run_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "up".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "migrate up v1->v2",
    )?;
    let up_v2_json = parse_cli_json(&up_v2_out.stdout, "migrate up v1->v2")?;
    assert!(
        up_v2_json["result"].get("client_cutover_notice").is_none(),
        "Gate A migration must not emit [breaking_client_cutover]: {up_v2_json}"
    );
    let up_v2_op_id = up_v2_json["result"]["migration_operation_id"]
        .as_str()
        .ok_or("missing migrate up migration_operation_id")?
        .to_owned();
    wait_for_migration_succeeded(ws, &up_v2_op_id).await?;
    let (mut grpc_v1, meta_v1) = ws.connect_app_client(&v1_app.credential_path).await?;
    let mut raw_client = RiffDbClient::connect_verified_tls(&ws.tls_config()?).await?;

    if !with_blocked_sagas {
        // The Gate A cutover happened with the v1 saga's second step still
        // pending. Release it: the persisted v1 invocation must execute through
        // the v1 -> v2 forward shim and complete the saga forward.
        let across_cutover = raw_client
            .get_saga(
                &in_flight_saga_id,
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_v1,
            )
            .await?
            .ok_or("in-flight v1 saga not found after cutover")?;
        assert_eq!(
            (across_cutover.status, across_cutover.step_count),
            (ClientSagaStatus::RunningForward, 1),
            "the v1 saga must still be in flight on step 2 after the cutover: {across_cutover:?}"
        );
        saga_barrier.release_deferred_forward_step(&in_flight_saga_id, 1);
        // The deferring executor's 30 s lease must expire before the
        // successor's worker claims the saga; wait for it, bounded.
        let awaiting_until = std::time::Instant::now() + Duration::from_secs(90);
        let terminal_saga = loop {
            let awaited = raw_client
                .await_saga(
                    &in_flight_saga_id,
                    Duration::from_secs(10),
                    AttemptBudget::new(3).expect("nonzero budget"),
                    &meta_v1,
                )
                .await?
                .ok_or("awaited in-flight v1 saga not found")?;
            if awaited.status != ClientSagaStatus::RunningForward
                || std::time::Instant::now() >= awaiting_until
            {
                break awaited;
            }
        };
        if terminal_saga.status != ClientSagaStatus::Completed {
            return Err(format!(
                "in-flight v1 saga must complete across Gate A cutover: {terminal_saga:?}"
            )
            .into());
        }
        assert_eq!(
            terminal_saga.terminal_outcome_name.as_deref(),
            Some("CompletedBoth")
        );
        assert_eq!(terminal_saga.step_count, 2);
    }

    // Open a v1 live query against the `[v1 ..= v2]` serving window BEFORE `application deploy`
    // activates v2 query/reactive modules, proving `v1` live queries bind under `v2` AND survive
    // in-place `ActivateCatalog` updates without `DefinitionChanged`!
    let mut v1_live_stream = grpc_v1
        .watch_named_query(&v1_watch_op, None, &meta_v1)
        .await?;
    let v1_live_under_v2 = timeout(LIVE_STREAM_TIMEOUT, v1_live_stream.message())
        .await?
        .map_err(|err| format!("v1 live snapshot under v2 failed: {err:?}"))?
        .ok_or("v1 live stream closed before snapshot under v2")?;
    match v1_live_under_v2 {
        ApplicationLiveQueryUpdate::Snapshot { result, .. } => {
            assert_eq!(result.outcome, "Found");
            assert_eq!(result.fields["accounts"].records.len(), 1);
        }
        other => return Err(format!("expected Snapshot under v2, got {other:?}").into()),
    }

    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "deploy".into(),
                "riffdb.application.json".into(),
                "--lock".into(),
                "riffdb.application.lock.json".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "deploy v2 modules",
    )?;
    let v2_app = read_locked_artifacts_and_bind_role(ws, 2)?;
    let (mut grpc_v2, meta_v2) = ws.connect_app_client(&v2_app.credential_path).await?;

    // 1a. Execute a v2 OpenAccount with `v2_memo = Some("vip-preserved")` and verify
    //     the ALREADY-OPEN v1 live query receives the live update without DefinitionChanged!
    let v2_open_a3 = execute_grpc_command(
        &mut grpc_v2,
        &meta_v2,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(2),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v2-open-a3".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(3)),
                ("balance".to_owned(), ApplicationValue::I64(300)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Charlie-V2".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
                (
                    "v2_memo".to_owned(),
                    ApplicationValue::String("vip-preserved".to_owned()),
                ),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(v2_open_a3.outcome.as_deref(), Some("Opened"));

    // Drain v1 live stream until it reflects 2 accounts in org_a (acc_1 + acc_3), proving
    // live rebinding across the serving-floor-preserving Gate A cutover!
    let mut saw_two_accounts_on_v1_live = false;
    for _ in 0..6 {
        let next_live = timeout(LIVE_STREAM_TIMEOUT, v1_live_stream.message())
            .await?
            .map_err(|err| format!("v1 live stream after v2 cutover failed: {err:?}"))?
            .ok_or("v1 live stream unexpectedly closed after Gate A cutover")?;
        match next_live {
            ApplicationLiveQueryUpdate::Reset { result, .. }
            | ApplicationLiveQueryUpdate::Snapshot { result, .. } => {
                if result.fields["accounts"].records.len() == 2 {
                    saw_two_accounts_on_v1_live = true;
                    break;
                }
            }
            ApplicationLiveQueryUpdate::Checkpoint(_) | ApplicationLiveQueryUpdate::Patch(_) => {}
            ApplicationLiveQueryUpdate::Terminal(term) => {
                return Err(format!(
                    "v1 live query terminated unexpectedly across Gate A cutover: {term:?}"
                )
                .into());
            }
        }
    }
    assert!(
        saw_two_accounts_on_v1_live,
        "pre-cutover v1 live query must stay open and observe v2 writes"
    );

    // 1b. Forward Command Shim (`v1` OpenAccount -> `v2` post-image with synthesized `tier_code = balance + 10`)!
    let v1_open_a4 = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v1-open-a4-shimmed".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(4)),
                ("balance".to_owned(), ApplicationValue::I64(400)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Delta-V1-Shimmed".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(v1_open_a4.outcome.as_deref(), Some("Opened"));
    let mut fence = v1_open_a4
        .commit_sequence
        .ok_or("missing commit_sequence")?;

    let get_a4_v2 = execute_grpc_query(
        &mut grpc_v2,
        &meta_v2,
        v2_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(4)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    assert_eq!(get_a4_v2.outcome, "Found");
    let a4_rec: &ApplicationRecord = get_a4_v2.fields["account"]
        .records
        .first()
        .ok_or("missing account record")?;
    assert_eq!(
        a4_rec.fields.get("tier_code"),
        Some(&ApplicationValue::I64(410)),
        "ForwardEntityShimV1 must synthesize tier_code = old.balance + 10 = 410"
    );
    assert_eq!(a4_rec.fields.get("v2_memo"), Some(&ApplicationValue::Null));

    // 1c. Preserve unknown v2 fields (`v2_memo = "vip-preserved"`) across a v1 `mutate` (`CreditAccount`)!
    let v1_mutate_a3 = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
        ApplicationCommand::new(
            "CreditAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v1-credit-a3".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(3)),
                ("delta".to_owned(), ApplicationValue::I64(50)),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(v1_mutate_a3.outcome.as_deref(), Some("Credited"));
    fence = v1_mutate_a3
        .commit_sequence
        .ok_or("missing commit_sequence")?;

    let get_a3_v2 = execute_grpc_query(
        &mut grpc_v2,
        &meta_v2,
        v2_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(3)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    let a3_rec = get_a3_v2.fields["account"]
        .records
        .first()
        .ok_or("missing a3")?;
    assert_eq!(
        a3_rec.fields.get("balance"),
        Some(&ApplicationValue::I64(350))
    );
    assert_eq!(
        a3_rec.fields.get("tier_code"),
        Some(&ApplicationValue::I64(310)),
        "ADR-0372 F-151: ForwardEntityShimV1 must preserve existing v2 tier_code = 310 on v1 mutate"
    );
    assert_eq!(
        a3_rec.fields.get("v2_memo"),
        Some(&ApplicationValue::String("vip-preserved".to_owned())),
        "v1 mutate must preserve unknown v2 field v2_memo untouched"
    );

    // 1d. Enforce active v2 invariant (`tier_code <= 10000`) AND active v2 unique constraint
    //     (`unique by_org_label_unique (org_id, label)`) on shimmed v1 commands!
    let v1_violate_inv = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v1-violate-v2-inv".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(99)),
                ("balance".to_owned(), ApplicationValue::I64(15_000)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("TooLargeForV2".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
            ]),
        )?,
        3,
    )
    .await;
    assert!(
        v1_violate_inv.is_err(),
        "shimmed v1 write violating v2 active invariant bounded_tier_code must fail closed"
    );

    let v1_violate_unique = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v1-violate-v2-unique".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(98)),
                ("balance".to_owned(), ApplicationValue::I64(100)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Alpha".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
            ]),
        )?,
        3,
    )
    .await;
    assert!(
        v1_violate_unique.is_err(),
        "shimmed v1 write violating v2 active unique constraint by_org_label_unique must fail closed"
    );

    // 1e. Execute a v1 transport batch (`ExecuteCommandBatch`) under v2 active!
    let batch_cmd_1 = IdempotentCommand::new(
        "OpenAccount",
        Some(1),
        proto_value(ApplicationValue::Record(BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v1-batch-open-5".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_a)),
            ("account_id".to_owned(), app_uuid(5)),
            ("balance".to_owned(), ApplicationValue::I64(500)),
            (
                "label".to_owned(),
                ApplicationValue::String("Echo-Batch".to_owned()),
            ),
            (
                "state".to_owned(),
                ApplicationValue::Enum("Open".to_owned()),
            ),
        ]))),
    )?;
    let batch_cmd_2 = IdempotentCommand::new(
        "OpenAccount",
        Some(1),
        proto_value(ApplicationValue::Record(BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String("v1-batch-open-51".to_owned()),
            ),
            ("org_id".to_owned(), app_uuid(org_a)),
            ("account_id".to_owned(), app_uuid(51)),
            ("balance".to_owned(), ApplicationValue::I64(600)),
            (
                "label".to_owned(),
                ApplicationValue::String("Foxtrot-Batch".to_owned()),
            ),
            (
                "state".to_owned(),
                ApplicationValue::Enum("Open".to_owned()),
            ),
        ]))),
    )?;
    let batch_results = raw_client
        .execute_idempotent_transport_batch_with_retry(
            vec![batch_cmd_1, batch_cmd_2],
            AttemptBudget::new(3).expect("nonzero budget"),
            &meta_v1,
        )
        .await?;
    assert_eq!(batch_results.len(), 2);
    for (idx, item) in batch_results.iter().enumerate() {
        let resp = item
            .as_ref()
            .map_err(|err| format!("batch item {idx} failed: {err}"))?;
        fence = fence.max(resp.commit_sequence);
    }

    let get_a5_v2 = execute_grpc_query(
        &mut grpc_v2,
        &meta_v2,
        v2_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(5)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    let a5_rec = get_a5_v2.fields["account"]
        .records
        .first()
        .ok_or("missing a5")?;
    assert_eq!(
        a5_rec.fields.get("balance"),
        Some(&ApplicationValue::I64(500))
    );
    assert_eq!(
        a5_rec.fields.get("tier_code"),
        Some(&ApplicationValue::I64(510))
    );

    let get_a51_v2 = execute_grpc_query(
        &mut grpc_v2,
        &meta_v2,
        v2_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(51)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    let a51_rec = get_a51_v2.fields["account"]
        .records
        .first()
        .ok_or("missing a51")?;
    assert_eq!(
        a51_rec.fields.get("balance"),
        Some(&ApplicationValue::I64(600))
    );
    assert_eq!(
        a51_rec.fields.get("tier_code"),
        Some(&ApplicationValue::I64(610))
    );

    // 1f. v1 Reactive Consumer (`AccountEvents` bound to v1 `reactive_module_hash`) reads events
    //     emitted by BOTH v1 and v2 commands!
    let v1_consumer = v1_app.build_consumer(org_a, "worker_v1")?;
    let v1_event_batch = grpc_v1
        .consume_event_stream(
            &v1_consumer,
            EventConsumerOptions {
                batch_limit: 16,
                in_flight_limit: 16,
                lease_seconds: 60,
                maximum_wait_nanos: 0,
            },
            &meta_v1,
        )
        .await?;
    assert!(
        v1_event_batch.events.len() >= 5,
        "v1 consumer must materialize both v1-emitted and v2-emitted AccountUpdated events, got {}",
        v1_event_batch.events.len()
    );

    if let Some((
        paused_saga_id,
        same_principal_paused_saga_id,
        meta_org_a_only,
        meta_same_principal_org_a_only,
        revoked_saga_id,
        meta_revoked_renewed,
    )) = blocked.as_ref()
    {
        // 1g. Saga gating on `riffdb contract retire-before 2`:
        //     While `paused_saga_id` (pinned to v1) is still non-terminal (`BlockedAuthority`),
        //     `contract retire-before 2` MUST refuse!
        let blocked_retire_out = run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "contract".into(),
                "retire-before".into(),
                "2".into(),
            ],
            Some(&ws.app_dir),
        )?;
        assert!(
            !blocked_retire_out.status.success(),
            "contract retire-before 2 must fail closed while v1 saga is non-terminal"
        );

        // F-76 (Pass-5 Decision 1): resuming a partition-scoped saga with a wider capability
        // (`meta_v1`, PartitionScope::All) MUST be denied both when `principal_id` differs
        // (`saga-org-a-only`) and when `principal_id` matches (`coex-app-service`), so neither
        // saga can ever be widened to touch `org_b`.
        let cross_principal_resume_err = raw_client
            .resume_saga(
                paused_saga_id,
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_v1,
            )
            .await
            .expect_err("wider unscoped capability with different principal_id must be denied resuming org_a-scoped saga");
        assert!(
            matches!(
                cross_principal_resume_err,
                ApplicationClientError::Client(riffdb_client_rust::ClientError::Public(ref err))
                    if err.kind() == PublicErrorKind::AuthorizationDenied
            ),
            "expected AuthorizationDenied for cross-principal widening resume, got {cross_principal_resume_err:?}"
        );
        let same_principal_resume_err = raw_client
            .resume_saga(
                same_principal_paused_saga_id,
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_v1,
            )
            .await
            .expect_err("wider unscoped capability with same principal_id must be denied resuming org_a-scoped saga");
        assert!(
            matches!(
                same_principal_resume_err,
                ApplicationClientError::Client(riffdb_client_rust::ClientError::Public(ref err))
                    if err.kind() == PublicErrorKind::AuthorizationDenied
            ),
            "expected AuthorizationDenied for same-principal widening resume, got {same_principal_resume_err:?}"
        );

        // Verify `org_b/acc_2` was NOT touched by either blocked org_a-scoped saga.
        let get_b2_before_v1_unscoped = execute_grpc_query(
            &mut grpc_v2,
            &meta_v2,
            v2_app.build_query(
                "GetAccount",
                BTreeMap::from([
                    ("org_id".to_owned(), app_uuid(org_b)),
                    ("account_id".to_owned(), app_uuid(2)),
                ]),
                None,
            )?,
        )
        .await?;
        let b2_before_rec = get_b2_before_v1_unscoped.fields["account"]
            .records
            .first()
            .ok_or("missing b2 before unscoped saga")?;
        assert_eq!(
            b2_before_rec.fields.get("balance"),
            Some(&ApplicationValue::I64(200)),
            "org_b balance must remain untouched after denied widening resume attempts"
        );

        a_blocked_authority_saga_terminates_after_cancel_and_unblocks_retire_before(
            ws,
            &mut raw_client,
            &mut grpc_v2,
            &meta_v2,
            &v2_app,
            &[
                (paused_saga_id, meta_org_a_only, 25),
                (
                    same_principal_paused_saga_id,
                    meta_same_principal_org_a_only,
                    5,
                ),
            ],
            (revoked_saga_id, meta_revoked_renewed, 55),
            (org_a, org_b),
        )
        .await?;
        drop(grpc_v1);
        drop(grpc_v2);
        drop(raw_client);
        server.shutdown()?;
        return Ok(());
    }

    // Also start and complete a brand-new v1-pinned saga while v2 is active!
    let new_v1_saga_cmd = ApplicationCommand::new(
        "CrossOrgCredit".to_owned(),
        Some(1),
        BTreeMap::from([
            (
                "__saga_op".to_owned(),
                ApplicationValue::String("start".to_owned()),
            ),
            (
                "request_id".to_owned(),
                ApplicationValue::String("saga-v1-under-v2".to_owned()),
            ),
            (
                "saga_id".to_owned(),
                ApplicationValue::String(uuid_str(502)),
            ),
            ("__await_millis".to_owned(), ApplicationValue::U64(5_000)),
            ("org_a".to_owned(), app_uuid(org_a)),
            ("account_a".to_owned(), app_uuid(1)),
            (
                "req_a".to_owned(),
                ApplicationValue::String("saga-v1-under-v2-a".to_owned()),
            ),
            ("delta_a".to_owned(), ApplicationValue::I64(10)),
            ("org_b".to_owned(), app_uuid(org_b)),
            ("account_b".to_owned(), app_uuid(2)),
            (
                "req_b".to_owned(),
                ApplicationValue::String("saga-v1-under-v2-b".to_owned()),
            ),
            ("delta_b".to_owned(), ApplicationValue::I64(15)),
        ]),
    )?;
    let new_v1_saga_res = execute_grpc_command(&mut grpc_v1, &meta_v1, new_v1_saga_cmd, 3).await?;
    assert_eq!(
        outcome_field(&new_v1_saga_res, "status"),
        Some(&ApplicationValue::String("completed".to_owned()))
    );
    by_identity_saga_operations_answer_with_the_start_identity(
        vec![
            ("v1", &mut grpc_v1, &meta_v1),
            ("v2", &mut grpc_v2, &meta_v2),
        ],
        &uuid_str(502),
        &new_v1_saga_res,
    )
    .await?;

    // A v1 Rust saga facade pins its contract version like every other binding
    // (ADR-0409 decision 1): started through `StableApplicationClient` while v2
    // is active, it runs the v1 plan, whose `CreditAccount` leaves `tier_code`
    // alone. Under the v2 plan it would add the 5 below to `tier_code`.
    let pinned_start = grpc_v1
        .start_saga(
            "CrossOrgCredit",
            Some(1),
            None,
            BTreeMap::from([
                (
                    "request_id".to_owned(),
                    ApplicationValue::String("rust-saga-v1-facade".to_owned()),
                ),
                (
                    "saga_id".to_owned(),
                    ApplicationValue::String(uuid_str(503)),
                ),
                ("org_a".to_owned(), app_uuid(org_a)),
                ("account_a".to_owned(), app_uuid(1)),
                (
                    "req_a".to_owned(),
                    ApplicationValue::String("rust-saga-v1-facade-a".to_owned()),
                ),
                ("delta_a".to_owned(), ApplicationValue::I64(0)),
                ("org_b".to_owned(), app_uuid(org_b)),
                ("account_b".to_owned(), app_uuid(2)),
                (
                    "req_b".to_owned(),
                    ApplicationValue::String("rust-saga-v1-facade-b".to_owned()),
                ),
                ("delta_b".to_owned(), ApplicationValue::I64(5)),
            ]),
            Some(Duration::from_secs(5)),
            AttemptBudget::new(3).expect("nonzero budget"),
            &meta_v1,
        )
        .await?;
    assert_eq!(
        pinned_start.instance.status,
        ClientSagaStatus::Completed,
        "the v1-pinned Rust saga start must complete: {pinned_start:?}"
    );

    // Verify org_b/acc_2 reflects every v1 saga, the one in flight across the cutover and the
    // two started under v2 (200 + 35 + 15 + 5 = 255), and preserves existing v2
    // `tier_code = 210` (ADR-0372 F-151)!
    let get_b2_v2 = execute_grpc_query(
        &mut grpc_v2,
        &meta_v2,
        v2_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_b)),
                ("account_id".to_owned(), app_uuid(2)),
            ]),
            None,
        )?,
    )
    .await?;
    let b2_rec = get_b2_v2.fields["account"]
        .records
        .first()
        .ok_or("missing b2")?;
    assert_eq!(
        b2_rec.fields.get("balance"),
        Some(&ApplicationValue::I64(255))
    );
    assert_eq!(
        b2_rec.fields.get("tier_code"),
        Some(&ApplicationValue::I64(210)),
        "a v1-pinned saga start ran the v2 plan"
    );

    // =========================================================================
    // SCENARIO 2: Gate B Symbolic Renames (v2 -> v3) — 3-version serving window
    //             `[v1 ..= v3]` + bidirectional cross-version idempotency replay!
    // =========================================================================
    // Drop v1 live stream before offline `migrate up v2->v3`, then reopen under `[v1 ..= v3]`.
    drop(v1_live_stream);
    stage_application_files(
        ws,
        3,
        &with_name_probe_saga(V3_CONTRACT, "AdjustAccount", "Adjusted"),
        QUERY_GET_V3,
        QUERY_LIST_V3,
        REACTIVE_V3,
        &[
            "OpenAccount",
            "AdjustAccount",
            "CrossOrgCredit",
            NAME_PROBE_SAGA,
        ],
        Some(("v2-to-v3", V2_TO_V3_MIGRATION)),
    )?;

    let plan_v3_out = require_cli_success(
        run_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "plan".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "migrate plan v2->v3",
    )?;
    let plan_v3_json = parse_cli_json(&plan_v3_out.stdout, "migrate plan v2->v3")?;
    assert_eq!(
        plan_v3_json["result"]["breaking_client_cutover"],
        Value::Bool(false)
    );
    assert_eq!(
        plan_v3_json["result"]["supported_parents"][0]["preserves_serving_floor"],
        Value::Bool(true)
    );

    drop(grpc_v1);
    drop(grpc_v2);
    drop(raw_client);

    let up_v3_out = require_cli_success(
        run_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "up".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "migrate up v2->v3",
    )?;
    let up_v3_json = parse_cli_json(&up_v3_out.stdout, "migrate up v2->v3")?;
    let up_v3_op_id = up_v3_json["result"]["migration_operation_id"]
        .as_str()
        .ok_or("missing v3 migrate up migration_operation_id")?
        .to_owned();
    wait_for_migration_succeeded(ws, &up_v3_op_id).await?;
    let (mut grpc_v1, meta_v1) = ws.connect_app_client(&v1_app.credential_path).await?;
    let (mut grpc_v2, meta_v2) = ws.connect_app_client(&v2_app.credential_path).await?;
    let mut raw_client = RiffDbClient::connect_verified_tls(&ws.tls_config()?).await?;

    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "deploy".into(),
                "riffdb.application.json".into(),
                "--lock".into(),
                "riffdb.application.lock.json".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "deploy v3 modules",
    )?;
    let v3_app = read_locked_artifacts_and_bind_role(ws, 3)?;
    let (mut grpc_v3, meta_v3) = ws.connect_app_client(&v3_app.credential_path).await?;

    // ADR-0409 Amendment 1: with v3 active (a third version, after Gate B
    // renames), the v1 instance still answers by identity with version 1
    // through the v1 and v3 clients, and the misnamed operations are still
    // refused. Gate B renames keep the CrossOrgCredit plan hash, so the
    // plan-hash half of the identity is proven against a stored hash that
    // differs from the active plan's in riffdb-server's saga worker tests.
    by_identity_saga_operations_answer_with_the_start_identity(
        vec![
            ("v1 under v3", &mut grpc_v1, &meta_v1),
            ("v3", &mut grpc_v3, &meta_v3),
        ],
        &uuid_str(502),
        &new_v1_saga_res,
    )
    .await?;

    // Reopen v1 live query under `[v1 ..= v3]` (proving 3-version serving window across Gate B
    // renames!) and keep it open across in-place `riffdb contract retire-before 2` in Scenario 3!
    let mut v1_live_stream = grpc_v1
        .watch_named_query(&v1_watch_op, None, &meta_v1)
        .await?;
    let v1_live_under_v3 = timeout(LIVE_STREAM_TIMEOUT, v1_live_stream.message())
        .await?
        .map_err(|err| format!("v1 live snapshot under v3 failed: {err:?}"))?
        .ok_or("v1 live stream closed before snapshot under v3")?;
    match v1_live_under_v3 {
        ApplicationLiveQueryUpdate::Snapshot { result, .. } => {
            assert_eq!(result.outcome, "Found");
            assert!(
                result.fields["accounts"].records.len() >= 2,
                "expected at least 2 accounts on v1 live snapshot under v3"
            );
        }
        other => return Err(format!("expected Snapshot under v3, got {other:?}").into()),
    }

    // 2a. Cross-version idempotency replay (v2 CreditAccount -> v3 AdjustAccount)!
    //     First execute under v2 (`CreditAccount` with `delta = 30`, outcome `Credited { balance }`),
    //     then replay the SAME idempotency key under v3 (`AdjustAccount` with `adjustment = 30`)
    //     and assert outcome projects to `Adjusted { updated_balance }` with the exact same commit_sequence!
    // Use the same capability in every request so only the contract version changes.
    let xver_v2_first = execute_grpc_command(
        &mut grpc_v3,
        &meta_v3,
        ApplicationCommand::new(
            "CreditAccount".to_owned(),
            Some(2),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("idem-v2-to-v3".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("delta".to_owned(), ApplicationValue::I64(30)),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(xver_v2_first.outcome.as_deref(), Some("Credited"));
    let expected_v2_bal = outcome_field(&xver_v2_first, "balance")
        .cloned()
        .ok_or("missing Credited.balance")?;

    let xver_v3_replay = execute_grpc_command(
        &mut grpc_v3,
        &meta_v3,
        ApplicationCommand::new(
            "AdjustAccount".to_owned(),
            Some(3),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("idem-v2-to-v3".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("adjustment".to_owned(), ApplicationValue::I64(30)),
            ]),
        )?,
        3,
    )
    .await?;
    assert!(
        xver_v3_replay.replayed,
        "v3 AdjustAccount must replay v2 CreditAccount"
    );
    assert_eq!(
        xver_v3_replay.commit_sequence,
        xver_v2_first.commit_sequence
    );
    assert_eq!(xver_v3_replay.outcome.as_deref(), Some("Adjusted"));
    assert_eq!(
        outcome_field(&xver_v3_replay, "updated_balance"),
        Some(&expected_v2_bal)
    );

    // 2b. Reverse cross-version idempotency replay (v3 AdjustAccount -> v1 & v2 CreditAccount)!
    let xver_v3_first = execute_grpc_command(
        &mut grpc_v3,
        &meta_v3,
        ApplicationCommand::new(
            "AdjustAccount".to_owned(),
            Some(3),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("idem-v3-to-v1".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("adjustment".to_owned(), ApplicationValue::I64(40)),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(xver_v3_first.outcome.as_deref(), Some("Adjusted"));
    let expected_v3_bal = outcome_field(&xver_v3_first, "updated_balance")
        .cloned()
        .ok_or("missing Adjusted.updated_balance")?;

    let xver_v1_replay = execute_grpc_command(
        &mut grpc_v3,
        &meta_v3,
        ApplicationCommand::new(
            "CreditAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("idem-v3-to-v1".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("delta".to_owned(), ApplicationValue::I64(40)),
            ]),
        )?,
        3,
    )
    .await?;
    assert!(
        xver_v1_replay.replayed,
        "v1 CreditAccount must replay v3 AdjustAccount"
    );
    assert_eq!(
        xver_v1_replay.commit_sequence,
        xver_v3_first.commit_sequence
    );
    assert_eq!(xver_v1_replay.outcome.as_deref(), Some("Credited"));
    assert_eq!(
        outcome_field(&xver_v1_replay, "balance"),
        Some(&expected_v3_bal)
    );

    // 2c. Renamed enum variant (`Open` in v1/v2 <-> `Active` in v3) and renamed entity/field (`Account.label` <-> `LedgerAccount.account_name`)!
    let v1_open_under_v3 = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
        ApplicationCommand::new(
            "OpenAccount".to_owned(),
            Some(1),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v1-open-under-v3".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(6)),
                ("balance".to_owned(), ApplicationValue::I64(600)),
                (
                    "label".to_owned(),
                    ApplicationValue::String("Foxtrot-Renamed".to_owned()),
                ),
                (
                    "state".to_owned(),
                    ApplicationValue::Enum("Open".to_owned()),
                ),
            ]),
        )?,
        3,
    )
    .await?;
    fence = v1_open_under_v3
        .commit_sequence
        .ok_or("missing commit_sequence")?;

    let get_a6_v3 = execute_grpc_query(
        &mut grpc_v3,
        &meta_v3,
        v3_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(6)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    let a6_v3_rec = get_a6_v3.fields["account"]
        .records
        .first()
        .ok_or("missing a6")?;
    assert_eq!(
        a6_v3_rec.fields.get("account_name"),
        Some(&ApplicationValue::String("Foxtrot-Renamed".to_owned()))
    );
    assert_eq!(
        a6_v3_rec.fields.get("state"),
        Some(&ApplicationValue::Enum("Active".to_owned()))
    );
    assert_eq!(
        a6_v3_rec.fields.get("tier_code"),
        Some(&ApplicationValue::I64(610))
    );

    // And v1 query projects `Active` back to `Open` and `account_name` back to `label`!
    let get_a6_v1 = execute_grpc_query(
        &mut grpc_v1,
        &meta_v1,
        v1_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(6)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    let a6_v1_rec = get_a6_v1.fields["account"]
        .records
        .first()
        .ok_or("missing a6 v1")?;
    assert_eq!(
        a6_v1_rec.fields.get("label"),
        Some(&ApplicationValue::String("Foxtrot-Renamed".to_owned()))
    );
    assert_eq!(
        a6_v1_rec.fields.get("state"),
        Some(&ApplicationValue::Enum("Open".to_owned()))
    );

    // And v3 reactive consumer (`LedgerAccountChanged`) materializes events emitted across v1, v2, and v3!
    let v3_consumer = v3_app.build_consumer(org_a, "worker_v3")?;
    let v3_event_batch = grpc_v3
        .consume_event_stream(
            &v3_consumer,
            EventConsumerOptions {
                batch_limit: 32,
                in_flight_limit: 32,
                lease_seconds: 60,
                maximum_wait_nanos: 0,
            },
            &meta_v3,
        )
        .await?;
    assert!(
        v3_event_batch.events.len() >= 8,
        "v3 consumer must materialize historical v1/v2 AccountUpdated + v3 LedgerAccountChanged events"
    );
    assert_eq!(v3_event_batch.events[0].event.name, "LedgerAccountChanged");
    assert!(
        v3_event_batch.events[0]
            .event
            .fields
            .contains_key("updated_balance")
    );

    // =========================================================================
    // SCENARIO 3: Manual `riffdb contract retire-before 2` (all < 2 sagas now
    //             terminal!), immediate fencing of v1, historical outcome lookup,
    //             and startup reciprocity across clean `riffdbd` restart!
    // =========================================================================
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "contract".into(),
                "retire-before".into(),
                "2".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "contract retire-before 2 after v1 sagas completed",
    )?;

    // 3a. v1 writes, v1 queries, v1 live queries, and v1 consumers are immediately fenced (`RDB-CONTRACT-0101`)!
    let fenced_v1_cmd = grpc_v1
        .execute_command(
            ApplicationCommand::new(
                "CreditAccount".to_owned(),
                Some(1),
                BTreeMap::from([
                    (
                        "req_key".to_owned(),
                        ApplicationValue::String("fenced-v1-cmd".to_owned()),
                    ),
                    ("org_id".to_owned(), app_uuid(org_a)),
                    ("account_id".to_owned(), app_uuid(1)),
                    ("delta".to_owned(), ApplicationValue::I64(1)),
                ]),
            )?,
            AttemptBudget::new(1).expect("nonzero budget"),
            &meta_v1,
        )
        .await
        .expect_err("retired v1 write must be fenced");
    assert_contract_mismatch(&fenced_v1_cmd, "retired v1 command")?;

    let fenced_v1_query = execute_grpc_query(
        &mut grpc_v1,
        &meta_v1,
        v1_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
            ]),
            None,
        )?,
    )
    .await
    .expect_err("retired v1 named query must be fenced");
    assert_contract_mismatch(&fenced_v1_query, "retired v1 query")?;

    let fenced_v1_consumer = grpc_v1
        .consume_event_stream(&v1_consumer, EventConsumerOptions::default(), &meta_v1)
        .await
        .expect_err("retired v1 consumer must be fenced");
    assert_contract_mismatch(&fenced_v1_consumer, "retired v1 consumer")?;

    // Trigger one v3 write so the still-open `v1_live_stream` wakes up, observes `1 < v_floor(2)`,
    // and emits `Terminal(definition_changed)`!
    let v3_wake_live = execute_grpc_command(
        &mut grpc_v3,
        &meta_v3,
        ApplicationCommand::new(
            "AdjustAccount".to_owned(),
            Some(3),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v3-wake-retired-live".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("adjustment".to_owned(), ApplicationValue::I64(5)),
            ]),
        )?,
        3,
    )
    .await?;
    let _ = v3_wake_live
        .commit_sequence
        .ok_or("missing commit_sequence")?;

    let mut saw_v1_live_terminal = false;
    for _ in 0..6 {
        let maybe_msg = timeout(LIVE_STREAM_TIMEOUT, v1_live_stream.message())
            .await?
            .map_err(|err| format!("retired v1 live stream poll error: {err:?}"))?;
        let Some(msg) = maybe_msg else {
            break;
        };
        if let ApplicationLiveQueryUpdate::Terminal(term) = msg {
            assert_eq!(term.reason, "LIVE_QUERY_TERMINAL_REASON_DEFINITION_CHANGED");
            saw_v1_live_terminal = true;
            break;
        }
    }
    assert!(
        saw_v1_live_terminal,
        "retired v1 live query must emit Terminal(definition_changed) once v_floor > 1"
    );

    // 3b. Historical `GetOutcome` (`ResolveCommandOutcome`) on a retired v1 commit MUST remain available (`MIG-015`)!
    let resolved_hist = raw_client
        .get_outcome(
            v1::GetOutcomeRequest {
                request_id: riffdb_client_rust::generate_request_id()?
                    .into_bytes()
                    .to_vec(),
                contract_lineage: LINEAGE.to_owned(),
                command_name: "OpenAccount".to_owned(),
                idempotency_key: "v1-open-a1".to_owned(),
                outcome_uri: None,
            },
            &meta_v1,
        )
        .await
        .map_err(|error| format!("historical outcome under the committing capability: {error}"))?;
    assert!(
        matches!(
            resolved_hist.result,
            Some(v1::get_outcome_response::Result::Found(_))
        ),
        "GetOutcome must still resolve historical retired v1 outcomes (MIG-015): {resolved_hist:?}"
    );

    // 3c. Meanwhile v2 and v3 (`[v2 ..= v3]`) continue serving concurrently, AND survive clean server restart!
    let v2_still_live = execute_grpc_command(
        &mut grpc_v2,
        &meta_v2,
        ApplicationCommand::new(
            "CreditAccount".to_owned(),
            Some(2),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v2-after-v1-retired".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("delta".to_owned(), ApplicationValue::I64(11)),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(v2_still_live.outcome.as_deref(), Some("Credited"));
    fence = v2_still_live
        .commit_sequence
        .ok_or("missing commit_sequence")?;

    drop(v1_live_stream);
    drop(grpc_v1);
    drop(grpc_v2);
    drop(grpc_v3);
    drop(raw_client);
    server.shutdown()?;

    let mut restarted = spawn_coexistence_server(ws, &server_opts)?;
    let (mut grpc_v1_re, meta_v1_re) = ws.connect_app_client(&v1_app.credential_path).await?;
    let (mut grpc_v2_re, meta_v2_re) = ws.connect_app_client(&v2_app.credential_path).await?;
    let (mut grpc_v3_re, meta_v3_re) = ws.connect_app_client(&v3_app.credential_path).await?;

    let v1_after_restart = execute_grpc_query(
        &mut grpc_v1_re,
        &meta_v1_re,
        v1_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
            ]),
            Some(fence),
        )?,
    )
    .await
    .expect_err("v1 must remain fenced after restart");
    assert_contract_mismatch(&v1_after_restart, "v1 query after restart")?;

    let v2_after_restart = execute_grpc_query(
        &mut grpc_v2_re,
        &meta_v2_re,
        v2_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    assert_eq!(v2_after_restart.outcome, "Found");

    let v3_after_restart = execute_grpc_query(
        &mut grpc_v3_re,
        &meta_v3_re,
        v3_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
            ]),
            Some(fence),
        )?,
    )
    .await?;
    assert_eq!(v3_after_restart.outcome, "Found");

    // =========================================================================
    // SCENARIO 4: Destructive Gate B step (`retire field` in v3 -> v4) advances
    //             `v_floor = 4` automatically and discloses `[breaking_client_cutover]`
    //             in BOTH `riffdb migrate plan` and `riffdb push --migrate`!
    // =========================================================================
    stage_application_files(
        ws,
        4,
        &with_name_probe_saga(V4_CONTRACT, "AdjustAccount", "Adjusted"),
        QUERY_GET_V4,
        QUERY_LIST_V3,
        REACTIVE_V4,
        &[
            "OpenAccount",
            "AdjustAccount",
            "CrossOrgCredit",
            NAME_PROBE_SAGA,
        ],
        Some(("v3-to-v4", V3_TO_V4_MIGRATION)),
    )?;
    // Read v4's proposed lock hash BEFORE push so `--accept-lock` authorizes the push ceremony!
    let v4_lock_bytes = fs::read(ws.app_dir.join("riffdb.application.lock.json"))?;
    let v4_lock_decoded = riffdb_query_module::ApplicationLock::decode_canonical(&v4_lock_bytes)
        .map_err(|err| format!("decode v4 lock: {err:?}"))?;
    let mut v4_lock_hex = String::with_capacity(64);
    for byte in v4_lock_decoded.identity().as_bytes() {
        use std::fmt::Write as _;
        let _ = write!(v4_lock_hex, "{byte:02x}");
    }
    let _ = &v3_app.lock_hash_hex;

    let plan_v4_out = require_cli_success(
        run_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "plan".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "migrate plan v3->v4 destructive",
    )?;
    let plan_v4_json = parse_cli_json(&plan_v4_out.stdout, "migrate plan v3->v4")?;
    assert_eq!(
        plan_v4_json["result"]["breaking_client_cutover"],
        Value::Bool(true)
    );
    assert_eq!(
        plan_v4_json["result"]["client_cutover_notice"],
        Value::String("[breaking_client_cutover]".to_owned())
    );
    assert_eq!(
        plan_v4_json["result"]["supported_parents"][0]["preserves_serving_floor"],
        Value::Bool(false)
    );

    drop(grpc_v1_re);
    drop(grpc_v2_re);
    drop(grpc_v3_re);

    let push_v4_out = require_cli_success(
        run_cli(
            [
                "--output".into(),
                "json".into(),
                "push".into(),
                "--migrate".into(),
                "--accept-lock".into(),
                v4_lock_hex.into(),
            ],
            Some(&ws.app_dir),
        )?,
        "push --migrate v3->v4 destructive",
    )?;
    let push_v4_json = parse_cli_json(&push_v4_out.stdout, "push --migrate v3->v4")?;
    assert_eq!(
        push_v4_json["result"]["client_cutover_notice"],
        Value::String("[breaking_client_cutover]".to_owned())
    );
    let push_v4_op_id = push_v4_json["result"]["migration_operation_id"]
        .as_str()
        .ok_or("missing v4 push --migrate migration_operation_id")?
        .to_owned();
    wait_for_migration_succeeded(ws, &push_v4_op_id).await?;
    let (grpc_v1_re, _meta_v1_re) = ws.connect_app_client(&v1_app.credential_path).await?;
    let (mut grpc_v2_re, meta_v2_re) = ws.connect_app_client(&v2_app.credential_path).await?;
    let (mut grpc_v3_re, meta_v3_re) = ws.connect_app_client(&v3_app.credential_path).await?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "application".into(),
                "deploy".into(),
                "riffdb.application.json".into(),
                "--lock".into(),
                "riffdb.application.lock.json".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "deploy v4 modules",
    )?;

    let v4_app = read_locked_artifacts_and_bind_role(ws, 4)?;
    let (mut grpc_v4, meta_v4) = ws.connect_app_client(&v4_app.credential_path).await?;

    // Both v2 and v3 are now below `v_floor = 4` and must fail closed with `RDB-CONTRACT-0101`!
    let fenced_v2_after_v4 = grpc_v2_re
        .execute_command(
            ApplicationCommand::new(
                "CreditAccount".to_owned(),
                Some(2),
                BTreeMap::from([
                    (
                        "req_key".to_owned(),
                        ApplicationValue::String("fenced-v2-after-v4".to_owned()),
                    ),
                    ("org_id".to_owned(), app_uuid(org_a)),
                    ("account_id".to_owned(), app_uuid(1)),
                    ("delta".to_owned(), ApplicationValue::I64(1)),
                ]),
            )?,
            AttemptBudget::new(1).expect("nonzero budget"),
            &meta_v2_re,
        )
        .await
        .expect_err("v2 write must be fenced after destructive v4 migration");
    assert_contract_mismatch(&fenced_v2_after_v4, "v2 command after v4")?;

    let fenced_v3_after_v4 = grpc_v3_re
        .execute_command(
            ApplicationCommand::new(
                "AdjustAccount".to_owned(),
                Some(3),
                BTreeMap::from([
                    (
                        "req_key".to_owned(),
                        ApplicationValue::String("fenced-v3-after-v4".to_owned()),
                    ),
                    ("org_id".to_owned(), app_uuid(org_a)),
                    ("account_id".to_owned(), app_uuid(1)),
                    ("adjustment".to_owned(), ApplicationValue::I64(1)),
                ]),
            )?,
            AttemptBudget::new(1).expect("nonzero budget"),
            &meta_v3_re,
        )
        .await
        .expect_err("v3 write must be fenced after destructive v4 migration");
    assert_contract_mismatch(&fenced_v3_after_v4, "v3 command after v4")?;

    let fenced_v3_query_after_v4 = execute_grpc_query(
        &mut grpc_v3_re,
        &meta_v3_re,
        v3_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
            ]),
            None,
        )?,
    )
    .await
    .expect_err("v3 query must be fenced after destructive v4 migration");
    assert_contract_mismatch(&fenced_v3_query_after_v4, "v3 query after v4")?;

    // And v4 serves writes and queries cleanly!
    let v4_adjust = execute_grpc_command(
        &mut grpc_v4,
        &meta_v4,
        ApplicationCommand::new(
            "AdjustAccount".to_owned(),
            Some(4),
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    ApplicationValue::String("v4-adjust-ok".to_owned()),
                ),
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
                ("adjustment".to_owned(), ApplicationValue::I64(99)),
            ]),
        )?,
        3,
    )
    .await?;
    assert_eq!(v4_adjust.outcome.as_deref(), Some("Adjusted"));
    let v4_fence = v4_adjust
        .commit_sequence
        .ok_or("missing v4 commit_sequence")?;

    let get_a1_v4 = execute_grpc_query(
        &mut grpc_v4,
        &meta_v4,
        v4_app.build_query(
            "GetAccount",
            BTreeMap::from([
                ("org_id".to_owned(), app_uuid(org_a)),
                ("account_id".to_owned(), app_uuid(1)),
            ]),
            Some(v4_fence),
        )?,
    )
    .await?;
    assert_eq!(get_a1_v4.outcome, "Found");

    drop(grpc_v1_re);
    drop(grpc_v2_re);
    drop(grpc_v3_re);
    drop(grpc_v4);
    restarted.shutdown()?;
    Ok(())
}
