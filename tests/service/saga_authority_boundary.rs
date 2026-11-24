// req: WF-005, WF-011, WF-012, WF-013, WF-015, ID-001, TXN-001, SGC-001, SGC-002, SGC-003, SGC-007, SGC-008, SGC-009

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
//!
//! On a catalog V3 store (`riffdb_catalog_v3_leg`) saga rows are V2 and
//! compensation runs under the capability pinned on the step it undoes
//! (`ADR-0381`): cancel never changes the saga's authority, a compensation that
//! cannot proceed parks `CompensationFailed` with a closed reason, and an
//! unscoped orchestrator may abandon such a saga through the administration
//! gRPC surface. The catalog V2 leg keeps the `ADR-0378` behaviour.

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

/// Sagas the authority database deploys beside `CrossOrgCredit`, so the
/// `ADR-0381` stuck reasons are reachable at the public boundary:
/// `CompensationProbe` undoes step 1 against an account the caller names
/// (another organization, or a missing account), and `NoHandlerProbe` has an
/// effectful step that declares no compensation. No transition of its plan
/// compensates (the compiler requires a handler wherever one does), so only a
/// cancel reaches the `NoHandler` park.
const PROBE_SAGAS: &str = r#"  saga CompensationProbe {
    partition_by org_a
    input request_id: string<128>
    input saga_id: uuid
    input org_a: uuid
    input account_a: uuid
    input req_a: string<128>
    input delta_a: i64
    input org_b: uuid
    input account_b: uuid
    input req_b: string<128>
    input delta_b: i64
    input org_c: uuid
    input account_c: uuid
    input req_c: string<128>
    idempotency_key request_id
    execution_role OrderOrchestrator

    step credit_a {
      command CreditAccount(req_a, org_a, account_a, delta_a)
      compensate CreditAccount(req_c, org_c, account_c, delta_a)
      on Credited (effectful) => next credit_b
      on AccountMissing (no_effect) => abort ProbeMissingA {}
    }

    step credit_b {
      command CreditAccount(req_b, org_b, account_b, delta_b)
      on Credited (effectful) => complete ProbeCompleted { balance_b: credit_b.balance }
      on AccountMissing (no_effect) => compensate ProbeMissingB {}
    }
  }

  saga NoHandlerProbe {
    partition_by org_a
    input request_id: string<128>
    input saga_id: uuid
    input org_a: uuid
    input account_a: uuid
    input req_a: string<128>
    input delta_a: i64
    input org_b: uuid
    input account_b: uuid
    input req_b: string<128>
    input delta_b: i64
    idempotency_key request_id
    execution_role OrderOrchestrator

    step credit_a {
      command CreditAccount(req_a, org_a, account_a, delta_a)
      on Credited (effectful) => next credit_b
      on AccountMissing (no_effect) => abort NoHandlerMissingA {}
    }

    step credit_b {
      command CreditAccount(req_b, org_b, account_b, delta_b)
      on Credited (effectful) => complete NoHandlerCompleted { balance_b: credit_b.balance }
      on AccountMissing (no_effect) => abort_uncompensated NoHandlerMissingB {}
    }
  }

"#;

fn authority_contract() -> String {
    V1_CONTRACT.replacen(
        "  saga CrossOrgCredit {",
        &format!("{PROBE_SAGAS}  saga CrossOrgCredit {{"),
        1,
    )
}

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
        self.capability_with_lifetime(capability, 3600).await
    }

    async fn capability_with_lifetime(
        &self,
        capability: SagaCapability<'_>,
        lifetime_seconds: u32,
    ) -> TestResult<CallMetadata> {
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
            "requested_lifetime_seconds": lifetime_seconds,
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
                    },
                    {
                        "type": "execute_saga",
                        "contract_lineage": LINEAGE,
                        "saga_name": "CompensationProbe"
                    },
                    {
                        "type": "execute_saga",
                        "contract_lineage": LINEAGE,
                        "saga_name": "NoHandlerProbe"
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
        &authority_contract(),
        QUERY_GET_V1,
        QUERY_LIST_V1,
        REACTIVE_V1,
        &[
            "OpenAccount",
            "CreditAccount",
            "CrossOrgCredit",
            "CompensationProbe",
            "NoHandlerProbe",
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
    cancel_rebinds_a_revoked_sagas_authority_to_a_no_wider_canceller_and_terminates(&mut fixture)
        .await?;
    cancel_terminates_a_saga_whose_capability_expired(&mut fixture).await?;
    cancel_by_a_narrower_capability_compensates_under_it(&mut fixture).await?;
    cancel_by_a_wider_capability_leaves_authority_unchanged(&mut fixture).await?;
    cancel_by_a_capability_that_cannot_compensate_parks_with_the_reason(&mut fixture).await?;
    resume_racing_cancel_never_drops_a_resubmitted_step(&mut fixture).await?;
    #[cfg(riffdb_catalog_v3_leg)]
    {
        cancel_with_no_handler_parks_no_handler_and_abandon_ends_it(&mut fixture).await?;
        denied_compensation_parks_and_resume_retries_the_same_identity(&mut fixture).await?;
        non_success_compensation_parks_and_abandon_records_the_step(&mut fixture).await?;
    }

    eprintln!("[saga_authority_boundary] scenarios passed; stopping the server");
    drop(fixture);
    server.shutdown()?;
    #[cfg(riffdb_catalog_v3_leg)]
    assert_saga_audit_rows(ws)?;
    Ok(())
}

/// Reads every service-audit record from the stopped server's database.
#[cfg(riffdb_catalog_v3_leg)]
fn stopped_service_audits(
    ws: &TestWorkspace,
) -> TestResult<Vec<riffdb_storage_api::StoredServiceAuditRecordV1>> {
    use riffdb_storage_api::{
        AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
        EvidencePageLimit, ReadableCapabilityDigestInventory, ReadableDigestKey,
        ReadableIdempotencyDigestInventory, StartupValidationInputs, StorageScanLimit,
        StoredAdministrationAuditRecordV1, StructuralEvidenceCursor, StructuralEvidenceOpen as _,
        StructuralEvidencePage, StructuralEvidenceSession as _, StructuralOpenOutcome,
    };
    use riffdb_types::{DigestKeyId, Timestamp};

    let key = || -> TestResult<ReadableDigestKey> {
        Ok(ReadableDigestKey::v1(
            DigestKeyId::new(1).ok_or("digest key id")?,
        ))
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs();
    let inputs = StartupValidationInputs::new(
        Timestamp::new(i64::try_from(now)?, 0)?,
        ReadableCapabilityDigestInventory::new(vec![key()?])?,
        ReadableIdempotencyDigestInventory::new(vec![key()?])?,
    );
    let store = riffdb_storage_redb::RedbStore::open(&ws.database_path)?;
    let mut session = store.begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(cursor, EvidencePageLimit::new(64).ok_or("page")?)? {
            StructuralEvidencePage::Page { next, .. } => cursor = next,
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_, historical) = riffdb_catalog::validate_catalog_history(&mut session)?.into_parts();
    let StructuralOpenOutcome::Clean(opened) = session.finish(end, historical)? else {
        return Err("a current store needs no migration".into());
    };
    let ports = opened
        .into_parts()
        .3
        .into_operational_after_catalog_validation()?;
    ports.wait_for_exact_locator_fixture_completion()?;
    let mut after = None;
    let mut service = Vec::new();
    // Bounded: this store holds at most a few thousand administration records.
    for _ in 0..256 {
        let request =
            AdministrationAuditScanRequest::new(after, StorageScanLimit::new(128).ok_or("limit")?);
        let (records, next) = match ports.scan_administration_audit(request)? {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => (records, Some(next_after)),
            AdministrationAuditScan::ExactEnd { records } => (records, None),
        };
        service.extend(records.into_iter().filter_map(|item| match item.value() {
            StoredAdministrationAuditRecordV1::Service(record) => Some(record.clone()),
            _ => None,
        }));
        match next {
            Some(next) => after = Some(next),
            None => return Ok(service),
        }
    }
    Err("the administration audit stream ends within its bound".into())
}

/// `ADR-0381` decisions 9 and 10 at the durable boundary: each abandon is one
/// audited Started and Succeeded pair naming the saga, the reason and the
/// uncompensated steps, a refused or replayed abandon writes no Succeeded
/// row, and every pinned compensating commit's audit rows carry the
/// discriminator naming its saga, step, capability and revision.
#[cfg(riffdb_catalog_v3_leg)]
fn assert_saga_audit_rows(ws: &TestWorkspace) -> TestResult<()> {
    use riffdb_types::{
        ServiceAuditLinkV1, ServiceAuditPhaseV1, ServiceAuditTargetV1, ServiceOperationV1,
    };

    let records = stopped_service_audits(ws)?;
    for (saga, uncompensated) in [(620_u32, vec![0_u16]), (621, vec![0]), (622, vec![0])] {
        let saga_id = uuid_bytes_for_saga(&uuid_str(saga));
        let abandons = records
            .iter()
            .filter(|record| record.operation() == ServiceOperationV1::AbandonSaga)
            .filter(|record| {
                record.targets().as_slice().iter().any(|target| {
                    matches!(target, ServiceAuditTargetV1::SagaAbandon(abandon)
                        if abandon.saga_id().as_bytes() == &saga_id)
                })
            })
            .collect::<Vec<_>>();
        let phases = abandons
            .iter()
            .map(|record| record.phase())
            .collect::<Vec<_>>();
        assert_eq!(
            phases,
            [ServiceAuditPhaseV1::Started, ServiceAuditPhaseV1::Succeeded],
            "saga {saga}: one audited abandon; the replay writes nothing"
        );
        assert_eq!(abandons[0].request_id(), abandons[1].request_id());
        assert_eq!(abandons[0].targets(), abandons[1].targets());
        let [ServiceAuditTargetV1::SagaAbandon(target)] = abandons[1].targets().as_slice() else {
            return Err(format!("saga {saga}: abandon audit has one saga target").into());
        };
        assert_eq!(
            target.reason(),
            "operator accepted the uncompensated effects"
        );
        assert_eq!(target.uncompensated_steps(), uncompensated.as_slice());
        assert!(abandons[1].principal().is_some(), "the operator is named");
    }

    let compensations = records
        .iter()
        .filter(|record| record.operation() == ServiceOperationV1::ExecuteCommand)
        .filter_map(|record| {
            record
                .targets()
                .as_slice()
                .iter()
                .find_map(|target| match target {
                    ServiceAuditTargetV1::SagaCompensation(value) => Some((record, value)),
                    _ => None,
                })
        })
        .collect::<Vec<_>>();
    let committed = compensations
        .iter()
        .filter(|(record, _)| record.phase() == ServiceAuditPhaseV1::Succeeded)
        .collect::<Vec<_>>();
    assert!(
        !committed.is_empty(),
        "a pinned compensating commit is audited with its discriminator"
    );
    for (record, target) in committed {
        assert!(matches!(record.link(), ServiceAuditLinkV1::Command { .. }));
        let principal = record.principal().ok_or("compensation audit principal")?;
        assert_eq!(principal.capability_id(), target.capability_id());
        assert_eq!(
            principal.capability_revision(),
            target.capability_revision()
        );
        assert!(
            compensations.iter().any(|(started, same)| {
                started.phase() == ServiceAuditPhaseV1::Started
                    && started.request_id() == record.request_id()
                    && same == target
            }),
            "the Started row carries the same discriminator"
        );
    }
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

    // The unscoped orchestrator cancels: its wider capability leaves the
    // saga's retained authority exactly as the queued command was authorized
    // under, so that command still passes authorization when it is submitted.
    let orchestrator = fixture.reader_meta.clone();
    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &orchestrator)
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

/// Parks a saga `BlockedAuthority` on step 2 with step 1 committed, by
/// revoking `revoked_capability_id` while step 2 is held.
async fn park_on_step_two_by_revocation(
    fixture: &mut Fixture<'_>,
    saga_id: &str,
    tag: &str,
    deltas: (i64, i64),
    owner: &CallMetadata,
    revoked_capability_id: &str,
    observer: &CallMetadata,
) -> TestResult<ClientSagaInstanceView> {
    fixture.barrier.hold_forward_step(saga_id, 1);
    fixture
        .admit(saga_id, tag, deltas.0, deltas.1, owner)
        .await?;
    fixture.barrier.wait_forward_step_held(saga_id, 1).await?;
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                fixture.ws.operator_config_path.clone().into_os_string(),
                "capability".into(),
                "revoke".into(),
                revoked_capability_id.to_owned().into(),
                "--reason".into(),
                "replaced".into(),
            ],
            None,
        )?,
        "revoke the saga owner's capability",
    )?;
    fixture.barrier.release_forward_step(saga_id, 1);
    let parked = fixture.settled(saga_id, observer).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "step 2 must be denied under the revoked capability: {parked:?}"
    );
    Ok(parked)
}

/// Parks a saga `BlockedAuthority` on step 2 with step 1 committed while its
/// capability stays valid, by withholding step 2's command.
async fn park_on_step_two_with_live_authority(
    fixture: &mut Fixture<'_>,
    saga_id: &str,
    tag: &str,
    deltas: (i64, i64),
    owner: &CallMetadata,
) -> TestResult<ClientSagaInstanceView> {
    fixture.barrier.detach_forward_step(saga_id, 1);
    fixture
        .admit(saga_id, tag, deltas.0, deltas.1, owner)
        .await?;
    fixture
        .barrier
        .wait_forward_step_detached(saga_id, 1)
        .await?;
    let parked = fixture.settled(saga_id, owner).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "the saga must be parked on step 2: {parked:?}"
    );
    Ok(parked)
}

/// Cancel moves the saga onto the canceller's capability when that capability
/// is no wider than the retained one, so compensation runs under it and one
/// cancel terminates a saga whose own capability was revoked. The revoked
/// capability causes no further write.
async fn cancel_rebinds_a_revoked_sagas_authority_to_a_no_wider_canceller_and_terminates(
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
    park_on_step_two_by_revocation(
        fixture,
        &saga_id,
        "revoked",
        (15, 16),
        &owner,
        &revoked_capability_id,
        &renewed,
    )
    .await?;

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
    let terminal = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "one cancel must terminate the saga under the canceller's capability: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 30);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// The same for a capability that expired rather than being revoked.
async fn cancel_terminates_a_saga_whose_capability_expired(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let both = [ORG_A, ORG_B];
    let short_lived = fixture
        .capability_with_lifetime(
            SagaCapability {
                principal_id: "expiring-owner",
                file_stem: "expiring-owner",
                organizations: Some(&both),
                capability_id: None,
            },
            5,
        )
        .await?;
    let renewed = fixture
        .capability(SagaCapability {
            principal_id: "expiring-owner",
            file_stem: "expiring-owner-renewed",
            organizations: Some(&both),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;
    let saga_id = uuid_str(609);
    fixture.barrier.hold_forward_step(&saga_id, 1);
    fixture
        .admit(&saga_id, "expired", 17, 18, &short_lived)
        .await?;
    fixture.barrier.wait_forward_step_held(&saga_id, 1).await?;
    // Wait on the observable condition, the credential no longer
    // authenticating, not on elapsed time.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while fixture
        .sagas
        .get_saga(&saga_id, budget(1), &short_lived)
        .await
        .is_ok()
    {
        if std::time::Instant::now() >= deadline {
            return Err("the short-lived capability never expired".into());
        }
        tokio::task::yield_now().await;
    }
    fixture.barrier.release_forward_step(&saga_id, 1);
    let parked = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "step 2 must be denied under the expired capability: {parked:?}"
    );

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &renewed)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert_eq!(cancelled.status, ClientSagaStatus::Compensating);
    let terminal = fixture.settled(&saga_id, &renewed).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "one cancel must terminate a saga whose capability expired: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 34);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// A canceller whose capability is narrower than the retained one, but still
/// covers the compensation, takes the saga over and finishes it.
async fn cancel_by_a_narrower_capability_compensates_under_it(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "narrowed-owner",
            file_stem: "narrowed-owner",
            organizations: Some(&[ORG_A, ORG_B]),
            capability_id: None,
        })
        .await?;
    let narrower = fixture
        .capability(SagaCapability {
            principal_id: "narrowed-owner",
            file_stem: "narrowed-owner-org-a",
            organizations: Some(&[ORG_A]),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;
    let saga_id = uuid_str(610);
    park_on_step_two_with_live_authority(fixture, &saga_id, "narrowed", (19, 20), &owner).await?;

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &narrower)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert_eq!(cancelled.status, ClientSagaStatus::Compensating);
    let terminal = fixture.settled(&saga_id, &narrower).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "the narrower capability covers step 1's compensation: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 38);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// An unscoped orchestrator may cancel any saga of its role, but its wider
/// capability never becomes the saga's authority: the retained, revoked
/// capability stays, compensation is denied under it, and a no-wider
/// capability then resumes the saga to its terminal state.
async fn cancel_by_a_wider_capability_leaves_authority_unchanged(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let revoked_capability_id = uuid_str(9_011);
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "widened-owner",
            file_stem: "widened-owner",
            organizations: Some(&[ORG_A]),
            capability_id: Some(&revoked_capability_id),
        })
        .await?;
    let renewed = fixture
        .capability(SagaCapability {
            principal_id: "widened-owner",
            file_stem: "widened-owner-renewed",
            organizations: Some(&[ORG_A]),
            capability_id: None,
        })
        .await?;
    let orchestrator = fixture.reader_meta.clone();
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;
    let saga_id = uuid_str(611);
    park_on_step_two_by_revocation(
        fixture,
        &saga_id,
        "widened",
        (21, 22),
        &owner,
        &revoked_capability_id,
        &renewed,
    )
    .await?;

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &orchestrator)
        .await?
        .ok_or("blocked saga not found on orchestrator cancel")?;
    assert_eq!(
        (cancelled.status, cancelled.step_count),
        (ClientSagaStatus::Compensating, 1),
        "the orchestrator's cancel still drops the blocked step: {cancelled:?}"
    );
    finish_cancel_by_a_wider_capability_leaves_authority_unchanged(
        &mut *fixture,
        &saga_id,
        &renewed,
        &orchestrator,
        balance_a,
        balance_b,
    )
    .await
}

/// A no-wider canceller whose capability cannot execute the compensating
/// command becomes the saga's authority all the same. Compensation is then
/// refused by ordinary command authorization and the saga parks with the
/// reason. Authority never widens afterwards, so the saga's original, wider
/// capability can no longer resume it.
async fn cancel_by_a_capability_that_cannot_compensate_parks_with_the_reason(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "stranded-owner",
            file_stem: "stranded-owner",
            organizations: Some(&[ORG_A, ORG_B]),
            capability_id: None,
        })
        .await?;
    // Covers org_b only: step 1's compensation targets org_a.
    let cannot_compensate = fixture
        .capability(SagaCapability {
            principal_id: "stranded-owner",
            file_stem: "stranded-owner-org-b",
            organizations: Some(&[ORG_B]),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let saga_id = uuid_str(612);
    park_on_step_two_with_live_authority(fixture, &saga_id, "stranded", (23, 24), &owner).await?;

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &cannot_compensate)
        .await?
        .ok_or("blocked saga not found on cancel")?;
    assert_eq!(cancelled.status, ClientSagaStatus::Compensating);
    finish_cancel_by_a_capability_that_cannot_compensate_parks_with_the_reason(
        &mut *fixture,
        &saga_id,
        &owner,
        balance_a,
    )
    .await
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
    // Cancelled by the unscoped orchestrator, whose wider capability never
    // replaces the saga's authority: the step in flight is then refused by
    // its fence alone.
    let orchestrator = fixture.reader_meta.clone();
    let cancel = fixture
        .cancel_in_background(&saga_id, &orchestrator)
        .await?;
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

/// Catalog V2 (`ADR-0378`) continuation of [`cancel_by_a_wider_capability_leaves_authority_unchanged`].
#[cfg(not(riffdb_catalog_v3_leg))]
async fn finish_cancel_by_a_wider_capability_leaves_authority_unchanged(
    fixture: &mut Fixture<'_>,
    saga_id: &str,
    renewed: &CallMetadata,
    orchestrator: &CallMetadata,
    balance_a: i64,
    balance_b: i64,
) -> TestResult<()> {
    let _ = orchestrator;
    let reparked = fixture.settled(saga_id, renewed).await?;
    assert_eq!(
        (reparked.status, reparked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "a wider canceller must not become the saga's authority: {reparked:?}"
    );
    assert_eq!(
        fixture.balance(ORG_A, 1).await?,
        balance_a + 21,
        "nothing ran under the wider capability or the revoked one"
    );

    let resumed = fixture
        .sagas
        .resume_saga(saga_id, budget(1), renewed)
        .await?
        .ok_or("reparked saga not found on resume")?;
    assert_eq!(resumed.status, ClientSagaStatus::Compensating);
    let terminal = fixture.settled(saga_id, renewed).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2)
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 42);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// Catalog V3 (`ADR-0381`) continuation of [`cancel_by_a_wider_capability_leaves_authority_unchanged`].
#[cfg(riffdb_catalog_v3_leg)]
async fn finish_cancel_by_a_wider_capability_leaves_authority_unchanged(
    fixture: &mut Fixture<'_>,
    saga_id: &str,
    renewed: &CallMetadata,
    orchestrator: &CallMetadata,
    balance_a: i64,
    balance_b: i64,
) -> TestResult<()> {
    // Cancel changed no authority, and step 1 compensates under the revoked
    // capability pinned on it: the saga terminates without a resume, and
    // nothing runs under the orchestrator's wider capability.
    let _ = renewed;
    let terminal = fixture.settled(saga_id, orchestrator).await?;
    assert_eq!(
        (terminal.status, terminal.step_count),
        (ClientSagaStatus::Compensated, 2),
        "compensation must run under the pinned, revoked capability: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 42);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    Ok(())
}

/// Catalog V2 (`ADR-0378`) continuation of [`cancel_by_a_capability_that_cannot_compensate_parks_with_the_reason`].
#[cfg(not(riffdb_catalog_v3_leg))]
async fn finish_cancel_by_a_capability_that_cannot_compensate_parks_with_the_reason(
    fixture: &mut Fixture<'_>,
    saga_id: &str,
    owner: &CallMetadata,
    balance_a: i64,
) -> TestResult<()> {
    let reparked = fixture.settled(saga_id, owner).await?;
    assert_eq!(
        (
            reparked.status,
            reparked.step_count,
            reparked.cancel_requested
        ),
        (ClientSagaStatus::BlockedAuthority, 1, true),
        "compensation must be refused under the canceller's capability: {reparked:?}"
    );
    assert_eq!(
        reparked.diagnostic_reason.as_deref(),
        Some("saga step command denied by current capability or policy"),
        "the saga must say why it is parked: {reparked:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 23);
    expect_denied(
        fixture.sagas.resume_saga(saga_id, budget(1), owner).await,
        "resume by the original capability, now wider than the saga's authority",
    )?;
    Ok(())
}

/// Catalog V3 (`ADR-0381`) continuation of [`cancel_by_a_capability_that_cannot_compensate_parks_with_the_reason`].
#[cfg(riffdb_catalog_v3_leg)]
async fn finish_cancel_by_a_capability_that_cannot_compensate_parks_with_the_reason(
    fixture: &mut Fixture<'_>,
    saga_id: &str,
    owner: &CallMetadata,
    balance_a: i64,
) -> TestResult<()> {
    // The canceller's capability never becomes the saga's authority: step 1
    // compensates under the owner's capability pinned on it.
    let terminal = fixture.settled(saga_id, owner).await?;
    assert_eq!(
        (
            terminal.status,
            terminal.step_count,
            terminal.cancel_requested
        ),
        (ClientSagaStatus::Compensated, 2, true),
        "compensation must run under the pinned capability: {terminal:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 46);
    Ok(())
}

/// Starts a probe saga without an inline await; the background worker drives it.
#[cfg(riffdb_catalog_v3_leg)]
async fn admit_probe(
    fixture: &mut Fixture<'_>,
    saga_name: &str,
    saga_id: &str,
    tag: &str,
    deltas: (i64, i64),
    compensation_target: Option<(u32, u32)>,
    owner: &CallMetadata,
) -> TestResult<()> {
    let mut input = Fixture::saga_input(tag, deltas.0, deltas.1);
    if let Some((organization, account)) = compensation_target {
        input.insert("org_c".to_owned(), app_uuid(organization));
        input.insert("account_c".to_owned(), app_uuid(account));
        input.insert(
            "req_c".to_owned(),
            ApplicationValue::String(format!("{tag}-undo-a")),
        );
    }
    let started = fixture
        .sagas
        .start_saga(saga_name, Some(saga_id), input, None, budget(3), owner)
        .await?;
    if started.disposition != ClientSagaDisposition::Admitted {
        return Err(format!("{tag}: probe saga was not newly admitted: {started:?}").into());
    }
    Ok(())
}

/// Submits the forward step command the barrier detached before the saga
/// parked. Cancel dropped that step and the saga is now `CompensationFailed`,
/// so its retained authority no longer admits the late command: it is refused
/// before the commit coordinator and the dropped step never takes effect.
#[cfg(riffdb_catalog_v3_leg)]
async fn submit_dropped_detached_step(fixture: &Fixture<'_>, saga_id: &str) -> TestResult<()> {
    fixture.barrier.submit_detached_forward_step(saga_id, 1);
    fixture
        .barrier
        .wait_forward_step_result(saga_id, 1, "other")
        .await?;
    assert!(
        !fixture
            .barrier
            .forward_step_reported(saga_id, 1, "committed"),
        "the dropped step's late command must never commit"
    );
    Ok(())
}

/// Calls the administration `AbandonSaga` RPC.
#[cfg(riffdb_catalog_v3_leg)]
async fn abandon(
    fixture: &Fixture<'_>,
    request: u32,
    saga_id: &str,
    reason: &str,
    caller: &CallMetadata,
) -> Result<riffdb_client_rust::v1::AbandonSagaResponse, riffdb_client_rust::ClientError> {
    let mut client = RiffDbClient::connect_verified_tls(
        &fixture
            .ws
            .tls_config()
            .map_err(|_| riffdb_client_rust::ClientError::ConnectionFailure)?,
    )
    .await?;
    client
        .abandon_saga(
            riffdb_client_rust::v1::AbandonSagaRequest {
                request_id: uuid_bytes_for(request).to_vec(),
                saga_id: uuid_bytes_for_saga(saga_id).to_vec(),
                reason: reason.to_owned(),
            },
            caller,
        )
        .await
}

#[cfg(riffdb_catalog_v3_leg)]
fn uuid_bytes_for_saga(saga_id: &str) -> [u8; 16] {
    *riffdb_client_rust::ApplicationUuid::from_text(saga_id.to_owned())
        .expect("valid saga uuid")
        .as_bytes()
}

#[cfg(riffdb_catalog_v3_leg)]
fn abandon_refusal(
    result: Result<riffdb_client_rust::v1::AbandonSagaResponse, riffdb_client_rust::ClientError>,
) -> Option<PublicErrorKind> {
    match result {
        Err(riffdb_client_rust::ClientError::Public(public)) => Some(public.kind()),
        _ => None,
    }
}

/// Asserts one abandon succeeded and returns its record.
#[cfg(riffdb_catalog_v3_leg)]
fn abandoned(
    result: Result<riffdb_client_rust::v1::AbandonSagaResponse, riffdb_client_rust::ClientError>,
    context: &str,
) -> TestResult<riffdb_client_rust::v1::AbandonedSaga> {
    match result?.result {
        Some(riffdb_client_rust::v1::abandon_saga_response::Result::Abandoned(saga)) => Ok(saga),
        other => Err(format!("{context}: expected an abandoned saga, got {other:?}").into()),
    }
}

/// Checks every refusal of `ADR-0381` decision 9 against a parked saga, then
/// abandons it as the unscoped orchestrator and checks the recorded steps,
/// the replay and that the saga is terminal for every later call.
#[cfg(riffdb_catalog_v3_leg)]
async fn abandon_parked_saga(
    fixture: &mut Fixture<'_>,
    saga_id: &str,
    owner: &CallMetadata,
    request_base: u32,
    expected_uncompensated: &[u32],
) -> TestResult<()> {
    // A scoped owner may cancel and resume its saga but never abandon it.
    assert_eq!(
        abandon_refusal(abandon(fixture, request_base, saga_id, "owner try", owner).await),
        Some(PublicErrorKind::AuthorizationDenied),
        "a scoped principal must not abandon"
    );
    // Reason bounds are typed validation failures and change nothing.
    let orchestrator = fixture.reader_meta.clone();
    assert!(
        abandon(
            fixture,
            request_base + 1,
            saga_id,
            &"x".repeat(1_025),
            &orchestrator
        )
        .await
        .is_err(),
        "an over-long reason must be refused"
    );
    let before = fixture.view(saga_id, &orchestrator).await?;
    assert_eq!(before.status, ClientSagaStatus::CompensationFailed);

    let record = abandoned(
        abandon(
            fixture,
            request_base + 2,
            saga_id,
            "operator accepted the uncompensated effects",
            &orchestrator,
        )
        .await,
        "orchestrator abandon",
    )?;
    assert_eq!(record.uncompensated_steps, expected_uncompensated);
    assert_eq!(record.reason, "operator accepted the uncompensated effects");
    assert!(!record.operator_principal_id.is_empty());
    assert_eq!(record.operator_capability_id.len(), 16);
    assert!(
        record.revision > before.revision,
        "{record:?} after {before:?}"
    );
    let terminal = fixture.view(saga_id, &orchestrator).await?;
    assert_eq!(
        (terminal.status, terminal.revision),
        (ClientSagaStatus::AbortedUncompensated, record.revision),
        "abandon is one terminal transition: {terminal:?}"
    );
    // Idempotent: a replay returns the same record and writes nothing.
    let replay = abandoned(
        abandon(fixture, request_base + 3, saga_id, "again", &orchestrator).await,
        "abandon replay",
    )?;
    assert_eq!(replay, record);
    assert_eq!(
        fixture.view(saga_id, &orchestrator).await?.revision,
        record.revision
    );
    // Terminal: resume and cancel change nothing.
    let resumed = fixture.sagas.resume_saga(saga_id, budget(1), owner).await;
    if let Ok(Some(view)) = &resumed {
        assert_eq!(view.status, ClientSagaStatus::AbortedUncompensated);
    }
    assert_eq!(
        fixture.view(saga_id, &orchestrator).await?.revision,
        record.revision
    );
    Ok(())
}

/// `ADR-0381` decision 8, the regression first recorded RED: cancel of a
/// saga whose committed effectful step declares no compensation used to loop
/// on an internal defect. It now parks `CompensationFailed` with `NoHandler`,
/// and only an operator abandon ends it.
#[cfg(riffdb_catalog_v3_leg)]
async fn cancel_with_no_handler_parks_no_handler_and_abandon_ends_it(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "no-handler-owner",
            file_stem: "no-handler-owner",
            organizations: Some(&[ORG_A, ORG_B]),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let saga_id = uuid_str(620);
    fixture.barrier.detach_forward_step(&saga_id, 1);
    admit_probe(
        fixture,
        "NoHandlerProbe",
        &saga_id,
        "no-handler",
        (31, 32),
        None,
        &owner,
    )
    .await?;
    fixture
        .barrier
        .wait_forward_step_detached(&saga_id, 1)
        .await?;
    let parked = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "the saga must be parked on step 2: {parked:?}"
    );
    // Abandon is refused while compensation can still run.
    let orchestrator = fixture.reader_meta.clone();
    assert_eq!(
        abandon_refusal(abandon(fixture, 7_100, &saga_id, "too early", &orchestrator).await),
        Some(PublicErrorKind::Validation),
        "a saga that is not CompensationFailed must not be abandoned"
    );

    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("no-handler saga not found on cancel")?;
    assert_eq!(cancelled.status, ClientSagaStatus::Compensating);
    let stuck = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (stuck.status, stuck.step_count),
        (ClientSagaStatus::CompensationFailed, 1),
        "a step without a handler must park the saga: {stuck:?}"
    );
    assert!(
        stuck
            .diagnostic_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("no_handler")),
        "the saga must name its stuck reason: {stuck:?}"
    );
    // Resume of NoHandler changes nothing.
    let resumed = fixture
        .sagas
        .resume_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("no-handler saga not found on resume")?;
    assert_eq!(
        (resumed.status, resumed.revision),
        (ClientSagaStatus::CompensationFailed, stuck.revision)
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 31);
    submit_dropped_detached_step(fixture, &saga_id).await?;
    abandon_parked_saga(fixture, &saga_id, &owner, 7_110, &[0]).await?;
    assert_eq!(
        fixture.balance(ORG_A, 1).await?,
        balance_a + 31,
        "abandon runs no command"
    );
    Ok(())
}

/// `ADR-0381` decisions 3, 7 and 8: a compensation outside the pinned
/// capability's partitions is denied under its pin with nothing committed;
/// resume re-drives the same identity without comparing authority, and the
/// denial persists because the pin never widens.
#[cfg(riffdb_catalog_v3_leg)]
async fn denied_compensation_parks_and_resume_retries_the_same_identity(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    // org_a only: step 2 (org_b) is denied forward, and step 1's compensation
    // (org_b) is denied under the pin.
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "denied-owner",
            file_stem: "denied-owner",
            organizations: Some(&[ORG_A]),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let balance_b = fixture.balance(ORG_B, 2).await?;
    let saga_id = uuid_str(621);
    admit_probe(
        fixture,
        "CompensationProbe",
        &saga_id,
        "denied",
        (33, 34),
        Some((ORG_B, 2)),
        &owner,
    )
    .await?;
    let parked = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (parked.status, parked.step_count),
        (ClientSagaStatus::BlockedAuthority, 1),
        "step 2 must be denied forward: {parked:?}"
    );
    let cancelled = fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("denied saga not found on cancel")?;
    assert_eq!(cancelled.status, ClientSagaStatus::Compensating);
    let stuck = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (stuck.status, stuck.step_count),
        (ClientSagaStatus::CompensationFailed, 1),
        "the compensation must be denied under its pin: {stuck:?}"
    );
    assert!(
        stuck
            .diagnostic_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("denied_under_pin")),
        "{stuck:?}"
    );

    // Resume returns it to Compensating with no authority comparison; the
    // same identity is re-driven and denied again, committing nothing.
    let resumed = fixture
        .sagas
        .resume_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("denied saga not found on resume")?;
    assert_eq!(resumed.status, ClientSagaStatus::Compensating);
    assert!(resumed.fencing_token > stuck.fencing_token);
    let restuck = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        (restuck.status, restuck.step_count),
        (ClientSagaStatus::CompensationFailed, 1),
        "{restuck:?}"
    );
    assert!(
        restuck
            .diagnostic_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("denied_under_pin")),
        "{restuck:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 33);
    assert_eq!(fixture.balance(ORG_B, 2).await?, balance_b);
    abandon_parked_saga(fixture, &saga_id, &owner, 7_120, &[0]).await?;
    Ok(())
}

/// `ADR-0381` decision 7: a compensating command that commits a non-success
/// outcome parks the saga with `OutcomeNotSuccess`; abandon records step 1 as
/// left uncompensated.
#[cfg(riffdb_catalog_v3_leg)]
async fn non_success_compensation_parks_and_abandon_records_the_step(
    fixture: &mut Fixture<'_>,
) -> TestResult<()> {
    let owner = fixture
        .capability(SagaCapability {
            principal_id: "non-success-owner",
            file_stem: "non-success-owner",
            organizations: Some(&[ORG_A, ORG_B]),
            capability_id: None,
        })
        .await?;
    let balance_a = fixture.balance(ORG_A, 1).await?;
    let saga_id = uuid_str(622);
    fixture.barrier.detach_forward_step(&saga_id, 1);
    // Account 99 does not exist, so the compensation returns AccountMissing.
    admit_probe(
        fixture,
        "CompensationProbe",
        &saga_id,
        "non-success",
        (35, 36),
        Some((ORG_A, 99)),
        &owner,
    )
    .await?;
    fixture
        .barrier
        .wait_forward_step_detached(&saga_id, 1)
        .await?;
    let parked = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(parked.status, ClientSagaStatus::BlockedAuthority);
    fixture
        .sagas
        .cancel_saga(&saga_id, budget(1), &owner)
        .await?
        .ok_or("non-success saga not found on cancel")?;
    let stuck = fixture.settled(&saga_id, &owner).await?;
    assert_eq!(
        stuck.status,
        ClientSagaStatus::CompensationFailed,
        "{stuck:?}"
    );
    assert!(
        stuck
            .diagnostic_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("outcome_not_success")),
        "{stuck:?}"
    );
    assert_eq!(fixture.balance(ORG_A, 1).await?, balance_a + 35);
    submit_dropped_detached_step(fixture, &saga_id).await?;
    abandon_parked_saga(fixture, &saga_id, &owner, 7_130, &[0]).await?;
    Ok(())
}
