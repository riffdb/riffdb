// req: WF-005, WF-011, WF-012, WF-013, ID-001, TXN-001

//! Saga resume and cancel authority rules at the public boundary: a real
//! `riffdbd` (`Standard` / `CoordinatorDurability::Group`), verified-TLS gRPC,
//! and CLI-issued capabilities (`ADR-0334`, `F-76`).
//!
//! The daemon child carries the fixture-only saga step probe, driven through
//! [`SagaStepBarrier`]: a hold keeps one step in flight so a saga is observably
//! running, and closed faults reproduce the states no client call can
//! schedule: a forward step that committed before the saga was recorded
//! `BlockedAuthority`, a step command still queued when it was, a cancel held
//! between its read and its atomic drop, and a drop that cannot be completed
//! (`ADR-0378`).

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

    /// Issues `cancel_saga` on its own connection, so the caller can drive
    /// the barrier while the cancel is held inside the daemon.
    async fn cancel_in_background(
        &self,
        saga_id: &str,
        caller: &CallMetadata,
    ) -> TestResult<
        tokio::task::JoinHandle<Result<Option<ClientSagaInstanceView>, ApplicationClientError>>,
    > {
        let mut client = RiffDbClient::connect_verified_tls(&self.ws.tls_config()?).await?;
        let saga_id = saga_id.to_owned();
        let caller = caller.clone();
        Ok(tokio::spawn(async move {
            client.cancel_saga(&saga_id, budget(1), &caller).await
        }))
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
    cancel_drops_a_blocked_invocation_and_an_unavailable_drop_changes_nothing(&mut fixture).await?;
    cancel_drops_a_blocked_forward_step_and_a_late_submission_cannot_commit(&mut fixture).await?;
    cancel_compensates_when_the_blocked_forward_step_commits_before_the_drop(&mut fixture).await?;
    cancel_of_a_saga_whose_capability_is_revoked_parks_on_compensation_until_resumed(&mut fixture)
        .await?;
    resume_racing_cancel_never_drops_a_resubmitted_step(&mut fixture).await?;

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

/// With no stored outcome under the blocked step's identity, cancel drops the
/// step and the saga compensates what it had committed. A drop that cannot be
/// completed is retryable and changes nothing.
async fn cancel_drops_a_blocked_invocation_and_an_unavailable_drop_changes_nothing(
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

    fixture.barrier.fail_blocked_step_drops(&saga_id);
    let unavailable = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await
        .expect_err("cancel must not proceed when the atomic drop cannot be completed");
    assert_eq!(
        public_kind(&unavailable),
        Some(PublicErrorKind::StorageUnavailable),
        "expected retryable StorageUnavailable, got {unavailable:?}"
    );
    assert_eq!(
        fixture.view(&saga_id, &owner).await?,
        blocked,
        "an unavailable drop must leave the saga untouched"
    );

    fixture.barrier.restore_blocked_step_drops(&saga_id)?;
    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert!(cancelled.cancel_requested);
    assert_eq!(
        (cancelled.status, cancelled.step_count),
        (ClientSagaStatus::Compensating, 1),
        "one cancel must drop the blocked step and start compensation: {cancelled:?}"
    );
    assert!(
        cancelled.fencing_token > blocked.fencing_token,
        "the drop supersedes every executor of the dropped step: {cancelled:?}"
    );
    let terminal = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "the cancelled saga must end Compensated: {terminal:?}"
    );
    // Step 1 is compensated once (`CreditAccount(.., delta_a)` again); the
    // dropped step 2 never ran.
    assert_eq!(fixture.balance(ORG_A, 1).await?, 128);
    assert_eq!(fixture.balance(ORG_B, 2).await?, 206);
    Ok(())
}

/// `ADR-0378` obligation `drop-first-late-step-cannot-commit`.
///
/// Step 2's command is fully prepared under the saga's current fencing token
/// and then withheld, and the saga is recorded `BlockedAuthority`: the state
/// left when one of two executors sharing a token is denied while the other's
/// command is still queued. Cancel drops the step. The queued command is then
/// submitted while the saga is still compensating, with its capability still
/// valid, so nothing but the saga step fence stands between it and a commit.
async fn cancel_drops_a_blocked_forward_step_and_a_late_submission_cannot_commit(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "drop-first-owner",
            file_stem: "drop-first-owner",
            organizations: Some(&[ORG_A, ORG_B]),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;
    let saga_id = uuid_str(605);
    fixture.barrier.detach_forward_step(&saga_id, 1);
    fixture.barrier.hold_compensating_step(&saga_id, 0);
    fixture.admit(&saga_id, "drop-first", 9, 10, &owner).await?;
    fixture
        .barrier
        .wait_forward_step_detached(&saga_id, 1)
        .await?;
    let blocked = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (
            blocked.status,
            blocked.step_count,
            blocked.current_step_index
        ),
        (ClientSagaStatus::BlockedAuthority, 1, 1),
        "the saga must be parked with step 2 pending and its command unsubmitted: {blocked:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 9);

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert!(cancelled.cancel_requested);
    assert_eq!(
        (cancelled.status, cancelled.step_count),
        (ClientSagaStatus::Compensating, 1),
        "cancel must drop the blocked step: {cancelled:?}"
    );
    assert!(cancelled.fencing_token > blocked.fencing_token);

    // The saga is held compensating, so it is not terminal and its retained
    // capability still authorizes the late command.
    fixture
        .barrier
        .wait_compensating_step_held(&saga_id, 0)
        .await?;
    fixture.barrier.submit_detached_forward_step(&saga_id, 1);
    fixture
        .barrier
        .wait_forward_step_result(&saga_id, 1, "superseded")
        .await?;
    assert!(
        !fixture
            .barrier
            .forward_step_reported(&saga_id, 1, "committed"),
        "the dropped step's late command must never commit"
    );
    assert_eq!(
        fixture.balance(ORG_B, 2).await?,
        balance_b,
        "the late command applied nothing"
    );

    fixture.barrier.release_compensating_step(&saga_id, 0);
    let terminal = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "the cancelled saga must terminate: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 18);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// `ADR-0378` obligation `commit-first-cancel-compensates`.
///
/// The same queued command, in the other order: cancel has read the parked
/// saga and is held immediately before its atomic drop when the command is
/// submitted and commits. The drop then finds the stored outcome, writes
/// nothing, and the saga compensates the step instead of losing it.
async fn cancel_compensates_when_the_blocked_forward_step_commits_before_the_drop(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "commit-first-owner",
            file_stem: "commit-first-owner",
            organizations: Some(&[ORG_A, ORG_B]),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;
    let saga_id = uuid_str(606);
    fixture.barrier.detach_forward_step(&saga_id, 0);
    fixture.barrier.hold_blocked_step_drop(&saga_id);
    fixture
        .admit(&saga_id, "commit-first", 11, 12, &owner)
        .await?;
    fixture
        .barrier
        .wait_forward_step_detached(&saga_id, 0)
        .await?;
    let blocked = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (
            blocked.status,
            blocked.step_count,
            blocked.current_step_index
        ),
        (ClientSagaStatus::BlockedAuthority, 0, 0),
        "the saga must be parked with step 1 pending and its command unsubmitted: {blocked:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a);

    let cancel = fixture.cancel_in_background(&saga_id, &owner).await?;
    fixture
        .barrier
        .wait_blocked_step_drop_held(&saga_id)
        .await?;
    fixture.barrier.submit_detached_forward_step(&saga_id, 0);
    fixture
        .barrier
        .wait_forward_step_result(&saga_id, 0, "committed")
        .await?;
    assert_eq!(
        fixture.balance(ORG_A, 1).await?,
        balance_a + 11,
        "the queued step committed between cancel's read and its drop"
    );

    fixture.barrier.release_blocked_step_drop(&saga_id);
    let cancelled = cancel.await??.ok_or("blocked saga not found on cancel")?;
    assert!(cancelled.cancel_requested);
    assert_eq!(
        cancelled.status,
        ClientSagaStatus::Compensating,
        "a step that committed before the drop is compensated, never dropped: {cancelled:?}"
    );
    let terminal = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "the ledger must hold the committed step and its compensation: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 22);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// Cancel drops the blocked forward step, but compensation is a step like any
/// other and runs under the saga's retained capability. When that capability
/// is revoked the saga parks again, on the compensating step, which cancel
/// never drops; a permitted capability then resumes it to its terminal state.
async fn cancel_of_a_saga_whose_capability_is_revoked_parks_on_compensation_until_resumed(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let both = [ORG_A, ORG_B];
    let revoked_capability_id = uuid_str(9_008);
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "revoked-owner",
            file_stem: "revoked-owner",
            organizations: Some(&both),
            capability_id: Some(&revoked_capability_id),
        })
        .await?;
    let renewed = fixture
        .capability(SagaCapability {
            principal_id: "revoked-owner",
            file_stem: "revoked-owner-renewed",
            organizations: Some(&both),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;

    let saga_id = uuid_str(608);
    fixture.barrier.hold_forward_step(&saga_id, 1);
    fixture.admit(&saga_id, "revoked", 15, 16, &owner).await?;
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
        "revoke the cancelled saga owner's capability",
    )?;
    fixture.barrier.release_forward_step(&saga_id, 1);
    let parked = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "step 2 must be denied under the revoked capability: {parked:?}"
    );

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &renewed)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert_eq!(
        (cancelled.status, cancelled.step_count),
        (ClientSagaStatus::Compensating, 1),
        "cancel must drop the blocked forward step: {cancelled:?}"
    );
    let reparked = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (
            reparked.status,
            reparked.step_count,
            reparked.cancel_requested
        ),
        (ClientSagaStatus::BlockedAuthority, 1, true),
        "compensation must be denied under the revoked capability: {reparked:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 15);

    // A second cancel finds a compensating step pending and drops nothing.
    let again = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &renewed)
        .await?
        .ok_or("reparked saga not found on cancel")?;
    assert_eq!(
        (again.status, again.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "cancel never drops a compensating step: {again:?}"
    );

    let resumed = fixture
        .sagas
        .resume_saga(&saga_id, budget(1), &renewed)
        .await?
        .ok_or("reparked saga not found on resume")?;
    assert_eq!(resumed.status, ClientSagaStatus::Compensating);
    let terminal = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "the resumed saga must finish compensating: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 30);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// `ADR-0378` obligation `resume-racing-cancel`, and cancel of a running saga.
///
/// Cancel has read a parked saga and is held before its drop when a resume
/// restarts the saga and its executor resubmits the step. The drop loses its
/// compare-and-swap: the resubmitted step is not dropped and the cancel is
/// recorded against the running saga instead. That cancel advances the
/// fencing token, so the step in flight is refused at commit with nothing
/// applied, re-driven by the next claimant once the superseded executor's
/// lease expires, and then compensated.
async fn resume_racing_cancel_never_drops_a_resubmitted_step(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let both = [ORG_A, ORG_B];
    let revoked_capability_id = uuid_str(9_007);
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "racing-owner",
            file_stem: "racing-owner",
            organizations: Some(&both),
            capability_id: Some(&revoked_capability_id),
        })
        .await?;
    let renewed = fixture
        .capability(SagaCapability {
            principal_id: "racing-owner",
            file_stem: "racing-owner-renewed",
            organizations: Some(&both),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;

    // The owner's capability is revoked while step 1 is held, so step 1 is
    // denied before it can commit and the saga parks with it pending.
    let saga_id = uuid_str(607);
    fixture.barrier.hold_forward_step(&saga_id, 0);
    fixture.admit(&saga_id, "racing", 13, 14, &owner).await?;
    fixture.barrier.wait_forward_step_held(&saga_id, 0).await?;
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
        "revoke the racing saga owner's capability",
    )?;
    fixture.barrier.release_forward_step(&saga_id, 0);
    let parked = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 0),
        "step 1 must be denied under the revoked capability: {parked:?}"
    );

    fixture.barrier.hold_blocked_step_drop(&saga_id);
    let cancel = fixture.cancel_in_background(&saga_id, &renewed).await?;
    fixture
        .barrier
        .wait_blocked_step_drop_held(&saga_id)
        .await?;

    fixture.barrier.rearm_forward_step_hold(&saga_id, 0)?;
    let resumed = fixture
        .sagas
        .resume_saga(&saga_id, budget(1), &renewed)
        .await?
        .ok_or("parked saga not found on resume")?;
    assert_eq!(resumed.status, ClientSagaStatus::RunningForward);
    fixture.barrier.wait_forward_step_held(&saga_id, 0).await?;
    let running = fixture.view(&saga_id, &renewed).await?;
    assert_eq!(
        (running.status, running.step_count, running.cancel_requested),
        (ClientSagaStatus::RunningForward, 0, false),
        "the resumed executor holds the resubmitted step in flight: {running:?}"
    );

    fixture.barrier.release_blocked_step_drop(&saga_id);
    let cancelled = cancel.await??.ok_or("resumed saga not found on cancel")?;
    assert_eq!(
        (
            cancelled.status,
            cancelled.step_count,
            cancelled.cancel_requested
        ),
        (ClientSagaStatus::RunningForward, 0, true),
        "the drop lost to the resume: the step is still pending and only the request is \
         recorded: {cancelled:?}"
    );
    assert!(
        cancelled.fencing_token > running.fencing_token,
        "cancel of a running saga supersedes its executor: {cancelled:?}"
    );

    // The executor's step was prepared under the token cancel just replaced.
    fixture.barrier.release_forward_step(&saga_id, 0);
    fixture
        .barrier
        .wait_forward_step_result(&saga_id, 0, "superseded")
        .await?;
    assert_eq!(
        fixture.balance(ORG_A, 1).await?,
        balance_a,
        "the superseded step applied nothing"
    );
    let still_running = fixture.view(&saga_id, &renewed).await?;
    assert_eq!(
        (still_running.status, still_running.step_count),
        (ClientSagaStatus::RunningForward, 0),
        "the superseded executor changed nothing: {still_running:?}"
    );

    // The next claimant re-drives the step under the same identity; it
    // commits, and the recorded cancel then compensates it.
    let mut terminal = still_running;
    for _ in 0..8 {
        terminal = fixture.settled(&saga_id, &renewed).await?;
        if terminal.status == ClientSagaStatus::Compensated {
            break;
        }
    }
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "the re-driven step must commit once and be compensated: {terminal:?}"
    );
    assert!(
        fixture
            .barrier
            .forward_step_reported(&saga_id, 0, "committed"),
        "the re-drive committed under the step's original identity"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 26);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}
