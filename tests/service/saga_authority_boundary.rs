// req: WF-005, WF-011, WF-012, WF-013, ID-001, TXN-001

//! Saga resume and cancel authority rules at the public boundary: a real
//! `riffdbd` (`Standard` / `CoordinatorDurability::Group`), verified-TLS gRPC,
//! and CLI-issued capabilities (`ADR-0334`, `F-76`).
//!
//! The daemon child carries the fixture-only saga step probe, driven through
//! [`SagaStepBarrier`]: a hold keeps one step in flight so a saga is observably
//! running, and two closed faults reproduce the states no client call can
//! schedule, a forward step that committed before the saga was recorded
//! `BlockedAuthority` and an outcome lookup that cannot be completed.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::Duration;

use base64::Engine as _;
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationValue, AttemptBudget, CallMetadata,
    ClientSagaDisposition, ClientSagaInstanceView, ClientSagaStatus, RiffDbClient,
    StableApplicationClient,
};
use riffdb_errors::PublicErrorKind;
use riffdb_types::{AggregateTypeId, PartitionKeyBuilder};

use super::saga_step_barrier::SagaStepBarrier;
use super::support::{
    CommitProfile, GRPC_AUDIENCE, ServerOptions, TestResult, TestWorkspace, app_uuid,
    execute_grpc_command, execute_grpc_query, require_cli_success, run_cli, uuid_str,
};
use super::{
    LINEAGE, QUERY_GET_V1, QUERY_LIST_V1, REACTIVE_V1, V1_CONTRACT, VersionArtifacts,
    bootstrap_migration_operator, read_locked_artifacts_and_bind_role, saga_step_barrier_dir,
    spawn_coexistence_server, stage_application_files, uuid_bytes_for,
};

const ORG_A: u32 = 100;
const ORG_B: u32 = 200;

fn budget(attempts: u32) -> AttemptBudget {
    AttemptBudget::new(attempts).expect("nonzero budget")
}

/// One CLI-issued capability able to run `CrossOrgCredit`.
struct SagaCapability<'a> {
    principal_id: &'a str,
    file_stem: &'a str,
    /// `None` grants every partition; otherwise exactly these organizations.
    organizations: Option<&'a [u32]>,
    capability_id: Option<&'a str>,
}

struct Fixture<'a> {
    ws: &'a TestWorkspace,
    barrier: SagaStepBarrier,
    app: VersionArtifacts,
    aggregate_type_id: AggregateTypeId,
    credit_stable_id: u32,
    reader: StableApplicationClient,
    reader_meta: CallMetadata,
    sagas: RiffDbClient,
}

impl Fixture<'_> {
    async fn capability(&self, capability: SagaCapability<'_>) -> TestResult<CallMetadata> {
        let partition_scope = match capability.organizations {
            None => serde_json::json!({"type": "all"}),
            Some(organizations) => {
                let mut partitions = Vec::with_capacity(organizations.len());
                for organization in organizations {
                    let mut builder = PartitionKeyBuilder::new(self.aggregate_type_id);
                    builder
                        .push_uuid(&uuid_bytes_for(*organization))
                        .map_err(|err| format!("partition key push_uuid failed: {err:?}"))?;
                    let key = builder
                        .finish()
                        .map_err(|err| format!("partition key build failed: {err:?}"))?;
                    partitions.push(serde_json::json!({
                        "contract_lineage": LINEAGE,
                        "partition_key":
                            base64::engine::general_purpose::STANDARD.encode(key.as_bytes()),
                    }));
                }
                serde_json::json!({"type": "explicit", "partitions": partitions})
            }
        };
        let mut audiences = vec![GRPC_AUDIENCE.to_owned(), self.ws.mcp_audience()];
        audiences.sort_unstable();
        let request = serde_json::json!({
            "principal_id": capability.principal_id,
            "actor_kind": "agent",
            "requested_lifetime_seconds": 3600,
            "audiences": audiences,
            "grant": {
                "tenant_scope": {"type": "global"},
                "partition_scope": partition_scope,
                "permissions": [
                    {
                        "type": "invoke_command",
                        "contract_lineage": LINEAGE,
                        "stable_id": self.credit_stable_id
                    },
                    {
                        "type": "execute_saga",
                        "contract_lineage": LINEAGE,
                        "saga_name": "CrossOrgCredit"
                    }
                ],
                "field_visibility": [],
                "max_scan_rows": 100,
                "approval_required": []
            }
        });
        let request_path = self
            .ws
            .root()
            .join(format!("{}-cap.json", capability.file_stem));
        let credential_path: PathBuf = self
            .ws
            .root()
            .join(format!("{}.credential", capability.file_stem));
        fs::write(&request_path, serde_json::to_vec(&request)?)?;
        fs::set_permissions(&request_path, fs::Permissions::from_mode(0o600))?;
        let mut arguments = vec![
            "--config".into(),
            self.ws.operator_config_path.clone().into_os_string(),
            "capability".into(),
            "create".into(),
            "--request".into(),
            request_path.into_os_string(),
        ];
        if let Some(capability_id) = capability.capability_id {
            arguments.push("--capability-id".into());
            arguments.push(capability_id.into());
        }
        arguments.push("--credential-output".into());
        arguments.push(credential_path.clone().into_os_string());
        require_cli_success(
            run_cli(arguments, None)?,
            "capability create saga credential",
        )?;
        let (_client, metadata) = self.ws.connect_app_client(&credential_path).await?;
        Ok(metadata)
    }

    fn saga_input(tag: &str, delta_a: i64, delta_b: i64) -> BTreeMap<String, ApplicationValue> {
        BTreeMap::from([
            (
                "request_id".to_owned(),
                ApplicationValue::String(format!("{tag}-request")),
            ),
            ("org_a".to_owned(), app_uuid(ORG_A)),
            ("account_a".to_owned(), app_uuid(1)),
            (
                "req_a".to_owned(),
                ApplicationValue::String(format!("{tag}-step-a")),
            ),
            ("delta_a".to_owned(), ApplicationValue::I64(delta_a)),
            ("org_b".to_owned(), app_uuid(ORG_B)),
            ("account_b".to_owned(), app_uuid(2)),
            (
                "req_b".to_owned(),
                ApplicationValue::String(format!("{tag}-step-b")),
            ),
            ("delta_b".to_owned(), ApplicationValue::I64(delta_b)),
        ])
    }

    /// Admits a saga without an inline await, so the background worker drives it.
    async fn admit(
        &mut self,
        saga_id: &str,
        tag: &str,
        delta_a: i64,
        delta_b: i64,
        owner: &CallMetadata,
    ) -> TestResult<()> {
        let started = self
            .sagas
            .start_saga(
                "CrossOrgCredit",
                Some(saga_id),
                Self::saga_input(tag, delta_a, delta_b),
                None,
                budget(3),
                owner,
            )
            .await?;
        if started.disposition != ClientSagaDisposition::Admitted {
            return Err(format!("{tag}: saga was not newly admitted: {started:?}").into());
        }
        Ok(())
    }

    async fn view(
        &mut self,
        saga_id: &str,
        caller: &CallMetadata,
    ) -> TestResult<ClientSagaInstanceView> {
        Ok(self
            .sagas
            .get_saga(saga_id, budget(3), caller)
            .await?
            .ok_or_else(|| format!("saga {saga_id} not found"))?)
    }

    async fn settled(
        &mut self,
        saga_id: &str,
        caller: &CallMetadata,
    ) -> TestResult<ClientSagaInstanceView> {
        Ok(self
            .sagas
            .await_saga(saga_id, Duration::from_secs(10), budget(3), caller)
            .await?
            .ok_or_else(|| format!("awaited saga {saga_id} not found"))?)
    }

    async fn balance(&mut self, organization: u32, account: u32) -> TestResult<i64> {
        let result = execute_grpc_query(
            &mut self.reader,
            &self.reader_meta,
            self.app.build_query(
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
            other => {
                Err(format!("account {organization}/{account} balance missing: {other:?}").into())
            }
        }
    }
}

fn public_kind(error: &ApplicationClientError) -> Option<PublicErrorKind> {
    match error {
        ApplicationClientError::Client(riffdb_client_rust::ClientError::Public(public)) => {
            Some(public.kind())
        }
        _ => None,
    }
}

fn expect_denied<T: std::fmt::Debug>(
    result: Result<T, ApplicationClientError>,
    context: &str,
) -> TestResult<()> {
    match result {
        Err(error) if public_kind(&error) == Some(PublicErrorKind::AuthorizationDenied) => Ok(()),
        other => Err(format!("{context}: expected AuthorizationDenied, got {other:?}").into()),
    }
}

pub(super) async fn run_saga_authority_boundary(ws: &TestWorkspace) -> TestResult<()> {
    let server_opts = ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    };
    let barrier = SagaStepBarrier::create(saga_step_barrier_dir(ws))?;
    let mut server = spawn_coexistence_server(ws, &server_opts)?;
    bootstrap_migration_operator(ws)?;
    stage_application_files(
        ws,
        1,
        V1_CONTRACT,
        QUERY_GET_V1,
        QUERY_LIST_V1,
        REACTIVE_V1,
        &["OpenAccount", "CreditAccount", "CrossOrgCredit"],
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
        "deploy v1 for saga authority",
    )?;
    let app = read_locked_artifacts_and_bind_role(ws, 1)?;
    let (mut reader, reader_meta) = ws.connect_app_client(&app.credential_path).await?;
    for (key, organization, account, opening) in [
        ("authority-open-a1", ORG_A, 1_u32, 100_i64),
        ("authority-open-b2", ORG_B, 2, 200),
    ] {
        let opened = execute_grpc_command(
            &mut reader,
            &reader_meta,
            ApplicationCommand::new(
                "OpenAccount".to_owned(),
                Some(1),
                BTreeMap::from([
                    (
                        "req_key".to_owned(),
                        ApplicationValue::String(key.to_owned()),
                    ),
                    ("org_id".to_owned(), app_uuid(organization)),
                    ("account_id".to_owned(), app_uuid(account)),
                    ("balance".to_owned(), ApplicationValue::I64(opening)),
                    ("label".to_owned(), ApplicationValue::String(key.to_owned())),
                    (
                        "state".to_owned(),
                        ApplicationValue::Enum("Open".to_owned()),
                    ),
                ]),
            )?,
            3,
        )
        .await?;
        assert_eq!(opened.outcome.as_deref(), Some("Opened"));
    }

    let bundle_bytes = fs::read(ws.app_dir.join("generated/riffdb.contract.bundle"))?;
    let bundle = riffdb_contract_ir::ContractBundle::decode(&bundle_bytes)?;
    let aggregate_type_id = bundle
        .schema()
        .aggregates()
        .first()
        .ok_or("missing Accounts aggregate")?
        .id();
    let credit_stable_id = bundle
        .commands()
        .iter()
        .find(|command| command.name() == "CreditAccount")
        .ok_or("missing CreditAccount")?
        .command_id()
        .get();
    let mut fixture = Fixture {
        ws,
        barrier,
        app,
        aggregate_type_id,
        credit_stable_id,
        reader,
        reader_meta,
        sagas: RiffDbClient::connect_verified_tls(&ws.tls_config()?).await?,
    };

    resume_of_a_running_saga_changes_nothing(&mut fixture).await?;
    no_wider_capability_replaces_authority_of_a_parked_saga(&mut fixture).await?;
    cancel_compensates_a_step_committed_before_blocked_authority(&mut fixture).await?;
    cancel_keeps_a_blocked_invocation_without_a_stored_outcome(&mut fixture).await?;

    drop(fixture);
    server.shutdown()?;
    Ok(())
}

/// A running saga cannot be taken over: every permitted resume is a no-op on
/// saga state, a wider capability and a foreign scoped principal are denied,
/// and the owner's executor then completes under the owner's authority.
async fn resume_of_a_running_saga_changes_nothing(fixture: &mut Fixture<'_>) -> TestResult<()> {
    let both = [ORG_A, ORG_B];
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "running-owner",
            file_stem: "running-owner",
            organizations: Some(&both),
            capability_id: None,
        })
        .await?;
    // Same principal, different capability, strictly narrower: org_a only.
    let narrower_same_principal = fixture
        .capability(SagaCapability {
            principal_id: "running-owner",
            file_stem: "running-owner-narrower",
            organizations: Some(&[ORG_A]),
            capability_id: None,
        })
        .await?;
    let wider_same_principal = fixture
        .capability(SagaCapability {
            principal_id: "running-owner",
            file_stem: "running-owner-wider",
            organizations: None,
            capability_id: None,
        })
        .await?;
    // Same grant as the owner, different principal: never the owner.
    let foreign_scoped = fixture
        .capability(SagaCapability {
            principal_id: "running-intruder",
            file_stem: "running-intruder",
            organizations: Some(&both),
            capability_id: None,
        })
        .await?;
    let unscoped_other_principal = fixture.reader_meta.clone();

    let saga_id = uuid_str(601);
    fixture.barrier.hold_forward_step(&saga_id, 0);
    fixture.admit(&saga_id, "running", 1, 2, &owner).await?;
    fixture.barrier.wait_forward_step_held(&saga_id, 0).await?;
    let before = fixture.view(&saga_id, &owner).await?;
    assert_eq!(before.status, ClientSagaStatus::RunningForward);
    assert_eq!(before.step_count, 0);

    let resumed = fixture
        .sagas
        .resume_saga(&saga_id, budget(1), &narrower_same_principal)
        .await?
        .ok_or("running saga not found on no-wider resume")?;
    assert_eq!(
        (resumed.status, resumed.revision, resumed.fencing_token),
        (before.status, before.revision, before.fencing_token),
        "a different capability's resume of a running saga must change nothing"
    );
    assert_eq!(
        fixture.view(&saga_id, &owner).await?,
        before,
        "saga state must be identical after a different capability resumed a running saga"
    );

    let owner_resumed = fixture
        .sagas
        .resume_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("running saga not found on owner resume")?;
    assert_eq!(owner_resumed.revision, before.revision);
    assert_eq!(
        fixture.view(&saga_id, &owner).await?,
        before,
        "the owner's resume of its running saga must not supersede the executor either"
    );

    for (wider, context) in [
        (&wider_same_principal, "wider capability, same principal"),
        (
            &unscoped_other_principal,
            "wider capability, other principal",
        ),
    ] {
        expect_denied(
            fixture.sagas.resume_saga(&saga_id, budget(1), wider).await,
            &format!("resume of a running saga by a {context}"),
        )?;
    }
    expect_denied(
        fixture
            .sagas
            .resume_saga(&saga_id, budget(1), &foreign_scoped)
            .await,
        "resume by a scoped principal that does not own the saga",
    )?;
    expect_denied(
        fixture
            .sagas
            .cancel_saga(&saga_id, budget(1), &foreign_scoped)
            .await,
        "cancel by a scoped principal that does not own the saga",
    )?;
    expect_denied(
        fixture
            .sagas
            .get_saga(&saga_id, budget(1), &foreign_scoped)
            .await,
        "get by a scoped principal that does not own the saga",
    )?;
    assert_eq!(
        fixture.view(&saga_id, &owner).await?,
        before,
        "denied resume and cancel attempts must leave the running saga untouched"
    );

    // The held executor was never fenced out, and the saga still runs under the
    // owner's authority: step 2 targets org_b, which the narrower capability
    // that resumed it could not have reached.
    fixture.barrier.release_forward_step(&saga_id, 0);
    let terminal = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (terminal.status, terminal.terminal_outcome_name.as_deref()),
        (ClientSagaStatus::Completed, Some("CompletedBoth")),
        "the owner's running saga must complete after the no-op resumes: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, 101);
    assert_eq!(fixture.balance(ORG_B, 2).await?, 202);
    Ok(())
}

/// A saga parked `BlockedAuthority` takes the authority of a different
/// capability that is no wider; a wider one stays denied while it is parked.
async fn no_wider_capability_replaces_authority_of_a_parked_saga(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let both = [ORG_A, ORG_B];
    let revoked_capability_id = uuid_str(9_001);
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "parked-owner",
            file_stem: "parked-owner",
            organizations: Some(&both),
            capability_id: Some(&revoked_capability_id),
        })
        .await?;
    let renewed = fixture
        .capability(SagaCapability {
            principal_id: "parked-owner",
            file_stem: "parked-owner-renewed",
            organizations: Some(&both),
            capability_id: None,
        })
        .await?;
    let wider_same_principal = fixture
        .capability(SagaCapability {
            principal_id: "parked-owner",
            file_stem: "parked-owner-wider",
            organizations: None,
            capability_id: None,
        })
        .await?;
    let unscoped_other_principal = fixture.reader_meta.clone();

    // Step 1 commits under the owner; the owner's capability is revoked while
    // step 2 is held, so step 2 is denied and the saga parks.
    let saga_id = uuid_str(602);
    fixture.barrier.hold_forward_step(&saga_id, 1);
    fixture.admit(&saga_id, "parked", 3, 4, &owner).await?;
    fixture.barrier.wait_forward_step_held(&saga_id, 1).await?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                fixture.ws.operator_config_path.clone().into_os_string(),
                "capability".into(),
                "revoke".into(),
                revoked_capability_id.clone().into(),
                "--reason".into(),
                "replaced".into(),
            ],
            None,
        )?,
        "revoke the saga owner's capability",
    )?;
    fixture.barrier.release_forward_step(&saga_id, 1);
    let parked = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "step 2 must be denied under the revoked capability: {parked:?}"
    );
    assert_eq!(fixture.balance(ORG_B, 2).await?, 202);

    for (wider, context) in [
        (&wider_same_principal, "wider capability, same principal"),
        (
            &unscoped_other_principal,
            "wider capability, other principal",
        ),
    ] {
        expect_denied(
            fixture.sagas.resume_saga(&saga_id, budget(1), wider).await,
            &format!("resume of a parked saga by a {context}"),
        )?;
    }
    assert_eq!(
        fixture.view(&saga_id, &renewed).await?,
        parked,
        "a denied wider resume must leave the parked saga untouched"
    );

    let resumed = fixture
        .sagas
        .resume_saga(&saga_id, budget(1), &renewed)
        .await?
        .ok_or("parked saga not found on no-wider resume")?;
    assert_eq!(resumed.status, ClientSagaStatus::RunningForward);
    assert!(
        resumed.revision > parked.revision && resumed.fencing_token > parked.fencing_token,
        "resuming a parked saga supersedes its executor: {resumed:?}"
    );
    // The retained capability is revoked for good, so step 2 can only have run
    // under the capability that resumed the saga.
    let terminal = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (terminal.status, terminal.terminal_outcome_name.as_deref()),
        (ClientSagaStatus::Completed, Some("CompletedBoth")),
        "the parked saga must complete under the no-wider capability: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, 104);
    assert_eq!(fixture.balance(ORG_B, 2).await?, 206);
    Ok(())
}

/// A forward step that committed before the saga was recorded
/// `BlockedAuthority` is compensated by cancel, never dropped.
async fn cancel_compensates_a_step_committed_before_blocked_authority(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "committed-owner",
            file_stem: "committed-owner",
            organizations: Some(&[ORG_A, ORG_B]),
            capability_id: None,
        })
        .await?;
    let saga_id = uuid_str(603);
    fixture.barrier.block_forward_step_after_commit(&saga_id, 0);
    fixture.admit(&saga_id, "committed", 5, 6, &owner).await?;
    fixture
        .barrier
        .wait_forward_step_blocked_after_commit(&saga_id, 0)
        .await?;
    let blocked = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (
            blocked.status,
            blocked.step_count,
            blocked.current_step_index
        ),
        (ClientSagaStatus::BlockedAuthority, 0, 0),
        "the saga must be parked with its first step still pending: {blocked:?}"
    );
    assert_eq!(
        fixture.balance(ORG_A, 1).await?,
        109,
        "the pending step's command committed before the saga was parked"
    );

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert!(cancelled.cancel_requested);
    assert_eq!(
        cancelled.status,
        ClientSagaStatus::Compensating,
        "a committed forward step must be compensated, never dropped: {cancelled:?}"
    );
    let terminal = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        terminal.status,
        ClientSagaStatus::Compensated,
        "the cancelled saga must end Compensated: {terminal:?}"
    );
    assert_eq!(
        terminal.step_count, 2,
        "the ledger must hold the committed forward step and its compensation: {terminal:?}"
    );
    // The declared compensation of `credit_a` is `CreditAccount(.., delta_a)`,
    // so exactly one compensation moves org_a/acc_1 by delta_a once more.
    assert_eq!(fixture.balance(ORG_A, 1).await?, 114);
    assert_eq!(
        fixture.balance(ORG_B, 2).await?,
        206,
        "the cancelled saga must never have reached step 2"
    );
    Ok(())
}

/// With no stored outcome, cancel records the request and keeps the pending
/// invocation; a lookup that cannot be completed is retryable and changes nothing.
async fn cancel_keeps_a_blocked_invocation_without_a_stored_outcome(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    // Scoped to org_a: step 2 (org_b) is denied before it can commit.
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "absent-owner",
            file_stem: "absent-owner",
            organizations: Some(&[ORG_A]),
            capability_id: None,
        })
        .await?;
    let saga_id = uuid_str(604);
    fixture.admit(&saga_id, "absent", 7, 8, &owner).await?;
    let blocked = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (
            blocked.status,
            blocked.step_count,
            blocked.current_step_index
        ),
        (ClientSagaStatus::BlockedAuthority, 1, 1),
        "step 2 must be denied for the org_a-scoped owner: {blocked:?}"
    );
    assert!(!blocked.cancel_requested);
    assert_eq!(fixture.balance(ORG_A, 1).await?, 121);

    fixture.barrier.fail_outcome_lookups(&saga_id);
    let unavailable = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await
        .expect_err("cancel must not proceed when the outcome lookup cannot be completed");
    assert_eq!(
        public_kind(&unavailable),
        Some(PublicErrorKind::StorageUnavailable),
        "expected retryable StorageUnavailable, got {unavailable:?}"
    );
    assert_eq!(
        fixture.view(&saga_id, &owner).await?,
        blocked,
        "an unavailable outcome lookup must leave the saga untouched"
    );

    fixture.barrier.restore_outcome_lookups(&saga_id)?;
    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert!(cancelled.cancel_requested);
    assert_eq!(
        (
            cancelled.status,
            cancelled.step_count,
            cancelled.current_step_index
        ),
        (ClientSagaStatus::BlockedAuthority, 1, 1),
        "an absent outcome must not let cancel drop the pending invocation: {cancelled:?}"
    );
    // Nothing drives a parked saga: it stays blocked and nothing is compensated.
    let still_blocked = fixture.view(&saga_id, &owner).await?;
    assert_eq!(
        (still_blocked.status, still_blocked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1)
    );
    assert!(still_blocked.cancel_requested);
    assert_eq!(fixture.balance(ORG_A, 1).await?, 121);
    assert_eq!(fixture.balance(ORG_B, 2).await?, 206);
    Ok(())
}
