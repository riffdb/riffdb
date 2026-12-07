// req: RAP-006, RAP-007, RAP-011
//! ADR-0425 OBL-0425-7: indexed selection row policy gives one answer on every
//! public surface. One application role names `FirstSlotAccess` and
//! `AnySlotAccess`; an owner and an outsider are bound to it. The OBL-0425-1
//! to 3 fixtures (passing over a hidden first candidate, a hidden-only prefix
//! answering `else` for `mutate first` and `mutate any`, 255 hidden candidates
//! ahead of an admitted one, and 256 vs 1,000 hidden candidates ending in the
//! `ResourceLimit` execution failure naming the hidden work ceiling) run through verified-TLS
//! gRPC (`StableApplicationClient`), the hosted MCP command tool, the `riffdb`
//! CLI and the `riffdb-driverd` SDK driver against one real `riffdbd` under
//! group durability.

use std::collections::BTreeMap;
use std::path::PathBuf;

use riffdb_client_rust::{
    ApplicationClientError, ApplicationErrorCode, ApplicationUuid, ApplicationValue, ClientError,
    generate_request_id, v1,
};
use riffdb_driver_host::{DriverResponse, DriverValue};
use riffdb_errors::{PublicErrorDetails, PublicErrorKind};
use riffdb_types::{ExecutionFailureCode, ExecutionLimitResource};
use serde_json::Value;

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, CommitProfile, DeployedApp, McpSession, ServerOptions,
    TestResult, TestWorkspace, execute_driver_command, execute_grpc_command, run_cli, uuid_str,
};

const ROLE: &str = "SelectionPolicyRole";
const OWNER: &str = "018f0000-0000-7000-8000-000000000201";
const OUTSIDER: &str = "018f0000-0000-7000-8000-000000000202";
const HIDDEN_SECRET: &str = "owner-hidden-slot-secret";
const ADMITTED_SECRET: &str = "outsider-admitted-slot-secret";
const ORG: u32 = 7_100;
const SURFACES: [&str; 4] = ["cli", "driver", "grpc", "mcp"];

fn contract_source() -> String {
    format!(
        r#"contract {CONTRACT_LINEAGE} version {CONTRACT_VERSION} {{
  entity FirstSlot {{
    key (org_id: uuid, pool_id: uuid, slot_id: uuid)
    field owner_id: uuid
    field available: bool
    field secret: string<64>
    index by_available (org_id, pool_id, available, slot_id)
  }}
  aggregate FirstSlots {{
    root FirstSlot
    partition_by org_id
    conflict_key (org_id, pool_id)
  }}
  row policy FirstSlotAccess on FirstSlot {{
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }}
  entity AnySlot {{
    key (org_id: uuid, pool_id: uuid, slot_id: uuid)
    field owner_id: uuid
    field available: bool
    field secret: string<64>
    index by_available (org_id, pool_id, available, slot_id)
  }}
  aggregate AnySlots {{
    root AnySlot
    partition_by org_id
    conflict_key (org_id, pool_id, slot_id)
  }}
  row policy AnySlotAccess on AnySlot {{
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }}
  bulk command SeedFirstSlots {{
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_ids: list<uuid, 1..200>
    input owner_id: uuid
    input secret: string<64>
    idempotency_key request_key
    for slot_id in slot_ids {{
      create FirstSlot(org_id, pool_id, slot_id) as slot else DuplicateFirstSlot {{}}
      set slot.owner_id = owner_id
      set slot.available = true
      set slot.secret = secret
    }}
    return SeededFirst {{}}
  }}
  bulk command SeedAnySlots {{
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    input slot_ids: list<uuid, 1..200>
    input owner_id: uuid
    input secret: string<64>
    idempotency_key request_key
    for slot_id in slot_ids {{
      create AnySlot(org_id, pool_id, slot_id) as slot else DuplicateAnySlot {{}}
      set slot.owner_id = owner_id
      set slot.available = true
      set slot.secret = secret
    }}
    return SeededAny {{}}
  }}
  command AllocateFirst {{
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    idempotency_key request_key
    mutate first FirstSlot.by_available(org_id, pool_id, true) as slot else NoCapacity {{}}
    require free: slot.available else NoCapacity {{}}
    set slot.available = false checked_by free
    return Allocated {{ slot_id: slot.slot_id, secret: slot.secret }}
  }}
  command AllocateAny {{
    input request_key: string<128>
    input org_id: uuid
    input pool_id: uuid
    idempotency_key request_key
    mutate any AnySlot.by_available(org_id, pool_id, true) as slot else NoCapacity {{}}
    require free: slot.available else NoCapacity {{}}
    set slot.available = false checked_by free
    return Allocated {{ slot_id: slot.slot_id, secret: slot.secret }}
  }}
}}
"#
    )
}

const QUERY_GET_FIRST_SLOT: &str = r#"
query GetFirstSlot(
    $org_id: FirstSlot.org_id,
    $pool_id: FirstSlot.pool_id,
    $slot_id: FirstSlot.slot_id,
) {
    one slot from FirstSlot
        where org_id == $org_id && pool_id == $pool_id && slot_id == $slot_id
        else NotFound

    return Found {
        slot: slot {
            slot_id
            available
        }
    }
    outcomes Found | NotFound
}
"#;

fn write_application(ws: &TestWorkspace) -> TestResult<()> {
    std::fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_source())?;
    std::fs::write(
        ws.app_dir.join("riffdb/queries/get_first_slot.riffq"),
        QUERY_GET_FIRST_SLOT,
    )?;
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "public-guarantees-selection-row-policy",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": CONTRACT_LINEAGE,
            "version": CONTRACT_VERSION
        },
        "generation": {
            "go": "generated/go/client.go",
            "rust": "generated/rust/client.rs",
            "typescript": "generated/typescript/client.ts",
            "python": "generated/python/client.py",
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": [],
        "query_modules": [
            {
                "name": "selection_policy_queries",
                "version": 1,
                "queries": [
                    { "name": "GetFirstSlot", "source": "riffdb/queries/get_first_slot.riffq" }
                ]
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetFirstSlot"],
                "commands": [
                    "AllocateAny",
                    "AllocateFirst",
                    "SeedAnySlots",
                    "SeedFirstSlots"
                ],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": [],
                "row_policies": ["AnySlotAccess", "FirstSlotAccess"]
            }
        ],
        "seed_inputs": []
    });
    std::fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum SurfaceDisposition {
    Outcome(String),
    ExecutionFailedResourceLimit,
}

#[derive(Debug)]
struct SurfaceAnswer {
    disposition: SurfaceDisposition,
    rendered: String,
    grpc_commit_sequence: Option<u64>,
}

struct Principal {
    credential_path: PathBuf,
    client_config: PathBuf,
    grpc: (
        riffdb_client_rust::StableApplicationClient,
        riffdb_client_rust::CallMetadata,
    ),
    mcp: McpSession,
    driver: crate::support::RunningDriverHost,
}

impl Principal {
    async fn bind(ws: &TestWorkspace, principal: &str, label: &str) -> TestResult<Self> {
        let credential =
            ws.bind_role_credential(ROLE, principal, &format!("{label}.credential"))?;
        let client_config = ws.root().join(format!("{label}-client.toml"));
        ws.write_client_config(&client_config, Some(&credential))?;
        let grpc = ws.connect_app_client(&credential).await?;
        let mcp = McpSession::connect(ws.mcp_address(), &credential)?;
        let driver = ws
            .spawn_driver_host(&credential, ROLE, &format!("{label}.sock"))
            .await?;
        Ok(Self {
            credential_path: credential,
            client_config,
            grpc,
            mcp,
            driver,
        })
    }

    async fn seed_slots(
        &mut self,
        app: &DeployedApp,
        principal_uuid: &str,
        bulk_cmd: &str,
        key_prefix: &str,
        pool: u32,
        slots: &[(u32, &str)],
    ) -> TestResult<()> {
        let owner_id = ApplicationUuid::from_text(principal_uuid)?;
        let org_id = ApplicationUuid::from_text(uuid_str(ORG))?;
        let pool_id = ApplicationUuid::from_text(uuid_str(pool))?;
        let (client, metadata) = &mut self.grpc;
        let mut idx = 0usize;
        while idx < slots.len() {
            let secret = slots[idx].1;
            let mut list = Vec::new();
            while idx < slots.len() && slots[idx].1 == secret && list.len() < 200 {
                list.push(ApplicationValue::Uuid(ApplicationUuid::from_text(
                    uuid_str(slots[idx].0),
                )?));
                idx += 1;
            }
            let res = execute_grpc_command(
                client,
                metadata,
                app.build_grpc_command(
                    bulk_cmd,
                    BTreeMap::from([
                        (
                            "request_key".to_owned(),
                            ApplicationValue::String(format!("{key_prefix}-{pool}-{idx}")),
                        ),
                        ("org_id".to_owned(), ApplicationValue::Uuid(org_id.clone())),
                        (
                            "pool_id".to_owned(),
                            ApplicationValue::Uuid(pool_id.clone()),
                        ),
                        ("slot_ids".to_owned(), ApplicationValue::List(list)),
                        (
                            "owner_id".to_owned(),
                            ApplicationValue::Uuid(owner_id.clone()),
                        ),
                        (
                            "secret".to_owned(),
                            ApplicationValue::String(secret.to_owned()),
                        ),
                    ]),
                )?,
                3,
            )
            .await
            .map_err(|e| format!("{bulk_cmd} failed: {e:?}"))?;
            assert!(matches!(
                res.outcome.as_deref(),
                Some("SeededFirst" | "SeededAny")
            ));
        }
        Ok(())
    }

    /// Runs `command` across all 4 surfaces, assigning each surface its own
    /// `(pool_id, request_key)` from `pools_by_surface` so mutating allocations
    /// never consume another surface's slot while re-invocations with the same
    /// `key_base` test idempotent replay on every surface.
    async fn run_on_surfaces(
        &mut self,
        ws: &TestWorkspace,
        app: &DeployedApp,
        command: &str,
        key_base: &str,
        pools_by_surface: &BTreeMap<&'static str, u32>,
    ) -> TestResult<BTreeMap<&'static str, SurfaceAnswer>> {
        let mut answers = BTreeMap::new();
        let org_text = uuid_str(ORG);

        // 1. gRPC
        {
            let pool_text = uuid_str(pools_by_surface["grpc"]);
            let key = format!("{key_base}-grpc");
            let (client, metadata) = &mut self.grpc;
            let cmd = app.build_grpc_command(
                command,
                BTreeMap::from([
                    ("request_key".to_owned(), ApplicationValue::String(key)),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(ApplicationUuid::from_text(org_text.as_str())?),
                    ),
                    (
                        "pool_id".to_owned(),
                        ApplicationValue::Uuid(ApplicationUuid::from_text(pool_text)?),
                    ),
                ]),
            )?;
            let ans = match execute_grpc_command(client, metadata, cmd, 1).await {
                Ok(res) => {
                    fn populate_uuid_text(val: &ApplicationValue) {
                        match val {
                            ApplicationValue::Uuid(u) => {
                                let _ = u.as_str();
                            }
                            ApplicationValue::Record(fields) => {
                                for v in fields.values() {
                                    populate_uuid_text(v);
                                }
                            }
                            ApplicationValue::List(items) => {
                                for v in items {
                                    populate_uuid_text(v);
                                }
                            }
                            _ => {}
                        }
                    }
                    if let Some(ref v) = res.outcome_value {
                        populate_uuid_text(v);
                    }
                    SurfaceAnswer {
                        disposition: SurfaceDisposition::Outcome(
                            res.outcome.ok_or("gRPC result missing outcome")?,
                        ),
                        rendered: format!("{:?}", res.outcome_value),
                        grpc_commit_sequence: res.commit_sequence,
                    }
                }
                Err(ApplicationClientError::Client(ClientError::Application(err)))
                    if err.code() == ApplicationErrorCode::CommandExecutionFailed
                        && err.execution_resource()
                            == Some(ExecutionLimitResource::HiddenWorkCeiling) =>
                {
                    SurfaceAnswer {
                        disposition: SurfaceDisposition::ExecutionFailedResourceLimit,
                        rendered: format!("{}:{}", err.code().as_str(), err.safe_message()),
                        grpc_commit_sequence: None,
                    }
                }
                Err(other) => {
                    return Err(
                        format!("{command} over gRPC failed unexpectedly: {other:?}").into(),
                    );
                }
            };
            answers.insert("grpc", ans);
        }

        // 2. MCP
        {
            let pool_text = uuid_str(pools_by_surface["mcp"]);
            let key = format!("{key_base}-mcp");
            let mcp = self.mcp.call_tool(
                &app.mcp_tool_name(command)?,
                serde_json::json!({
                    "request_key": key,
                    "org_id": org_text,
                    "pool_id": pool_text,
                }),
            )?;
            let ans = match mcp["result"]["isError"].as_bool() {
                Some(false) => SurfaceAnswer {
                    disposition: SurfaceDisposition::Outcome(
                        outcome_name(&mcp["result"]["structuredContent"]["outcome"])
                            .ok_or_else(|| format!("MCP missing outcome: {mcp}"))?,
                    ),
                    rendered: mcp["result"].to_string(),
                    grpc_commit_sequence: None,
                },
                Some(true) => {
                    let err_text = mcp["result"]["content"][0]["text"]
                        .as_str()
                        .ok_or_else(|| format!("MCP error missing text: {mcp}"))?;
                    let err_json: Value = serde_json::from_str(err_text)?;
                    if err_json["code"].as_str() == Some("command_execution_failed")
                        && err_json["execution_failure"].as_u64()
                            == Some(u64::from(ExecutionFailureCode::ResourceLimit.code()))
                        && err_json["resource"].as_str()
                            == Some(ExecutionLimitResource::HiddenWorkCeiling.as_str())
                    {
                        SurfaceAnswer {
                            disposition: SurfaceDisposition::ExecutionFailedResourceLimit,
                            rendered: err_text.to_owned(),
                            grpc_commit_sequence: None,
                        }
                    } else {
                        return Err(
                            format!("{command} over MCP unexpected error: {err_text}").into()
                        );
                    }
                }
                None => return Err(format!("{command} over MCP malformed: {mcp}").into()),
            };
            answers.insert("mcp", ans);
        }

        // 3. CLI
        {
            let pool_text = uuid_str(pools_by_surface["cli"]);
            let key = format!("{key_base}-cli");
            let cli_input = serde_json::json!({
                "request_key": key,
                "org_id": org_text,
                "pool_id": pool_text,
            });
            let cli = run_cli(
                [
                    "--config".into(),
                    self.client_config.clone().into_os_string(),
                    "--output".into(),
                    "json".into(),
                    "command".into(),
                    "run".into(),
                    command.into(),
                    "--input-json".into(),
                    cli_input.to_string().into(),
                ],
                Some(&ws.app_dir),
            )?;
            let stdout = String::from_utf8_lossy(&cli.stdout).into_owned();
            let stderr = String::from_utf8_lossy(&cli.stderr).into_owned();
            let ans = if cli.status.success() {
                let cli_json: Value = serde_json::from_str(&stdout)?;
                SurfaceAnswer {
                    disposition: SurfaceDisposition::Outcome(
                        find_outcome(&cli_json)
                            .ok_or_else(|| format!("CLI missing outcome: {cli_json}"))?,
                    ),
                    rendered: stdout,
                    grpc_commit_sequence: None,
                }
            } else {
                let combined = format!("{stdout}{stderr}");
                let envelope = combined
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .find(|value| value["ok"].as_bool() == Some(false));
                if envelope.is_some_and(|value| {
                    let error = &value["error"];
                    error["type"].as_str() == Some("application")
                        && error["code"].as_str() == Some("RDB-COMMAND-0102")
                        && error["resource"].as_str()
                            == Some(ExecutionLimitResource::HiddenWorkCeiling.as_str())
                }) {
                    SurfaceAnswer {
                        disposition: SurfaceDisposition::ExecutionFailedResourceLimit,
                        rendered: combined,
                        grpc_commit_sequence: None,
                    }
                } else {
                    return Err(format!("{command} over CLI unexpected failure: {combined}").into());
                }
            };
            answers.insert("cli", ans);
        }

        // 4. SDK driver
        {
            let pool_text = uuid_str(pools_by_surface["driver"]);
            let key = format!("{key_base}-driver");
            let mut socket = self.driver.connect(ROLE).await?;
            let driver_res = execute_driver_command(
                &mut socket,
                app,
                command,
                BTreeMap::from([
                    ("request_key".to_owned(), DriverValue::String(key)),
                    ("org_id".to_owned(), DriverValue::Uuid(org_text.clone())),
                    ("pool_id".to_owned(), DriverValue::Uuid(pool_text)),
                ]),
                1,
            )
            .await;
            let ans = match driver_res {
                Ok(DriverResponse::Result {
                    value: DriverValue::Record(top),
                    ..
                }) => {
                    let Some(DriverValue::Enum(outcome)) = top.get("outcome") else {
                        return Err(format!("driver missing outcome: {top:?}").into());
                    };
                    SurfaceAnswer {
                        disposition: SurfaceDisposition::Outcome(outcome.clone()),
                        rendered: format!("{top:?}"),
                        grpc_commit_sequence: None,
                    }
                }
                Ok(other) => {
                    return Err(format!("unexpected driver response: {other:?}").into());
                }
                Err(error)
                    if error.kind == "application"
                        && error.details.as_ref().is_some_and(|details| {
                            details["code"].as_str() == Some("RDB-COMMAND-0102")
                                && details["resource"].as_str()
                                    == Some(ExecutionLimitResource::HiddenWorkCeiling.as_str())
                        }) =>
                {
                    SurfaceAnswer {
                        disposition: SurfaceDisposition::ExecutionFailedResourceLimit,
                        rendered: format!("{} {:?}", error.kind, error.details),
                        grpc_commit_sequence: None,
                    }
                }
                Err(error) => {
                    return Err(format!(
                        "{command} over driver failed unexpectedly: {:?} {:?}",
                        error.kind, error.details
                    )
                    .into());
                }
            };
            answers.insert("driver", ans);
        }

        Ok(answers)
    }

    async fn shutdown(mut self) -> TestResult<()> {
        self.driver.shutdown().await
    }
}

fn outcome_name(value: &Value) -> Option<String> {
    value
        .as_str()
        .or_else(|| value.get("outcome_name").and_then(Value::as_str))
        .or_else(|| value.get("type").and_then(Value::as_str))
        .map(str::to_owned)
}

fn find_outcome(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => map
            .get("outcome_type")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| map.get("outcome").and_then(outcome_name))
            .or_else(|| map.values().find_map(find_outcome)),
        Value::Array(items) => items.iter().find_map(find_outcome),
        _ => None,
    }
}

fn assert_surface_agreement(
    context: &str,
    answers: &BTreeMap<&'static str, SurfaceAnswer>,
    expected: &SurfaceDisposition,
    required_tokens: &[&str],
    forbidden_tokens: &[&str],
) {
    assert_eq!(
        answers.keys().copied().collect::<Vec<_>>(),
        SURFACES,
        "{context}: all 4 surfaces must answer"
    );
    for (surface, answer) in answers {
        assert_eq!(
            &answer.disposition, expected,
            "{context}: {surface} disposition mismatch: {}",
            answer.rendered
        );
        for required in required_tokens {
            assert!(
                answer.rendered.contains(required),
                "{context}: {surface} missing expected token {required:?}: {}",
                answer.rendered
            );
        }
        for forbidden in forbidden_tokens {
            assert!(
                !answer.rendered.contains(forbidden),
                "{context}: {surface} leaked forbidden token {forbidden:?}: {}",
                answer.rendered
            );
        }
    }
}

pub(crate) async fn run() -> TestResult<()> {
    selection_row_policy_agrees_across_grpc_mcp_cli_and_driver().await
}

// req: RAP-006, RAP-007, RAP-011
async fn selection_row_policy_agrees_across_grpc_mcp_cli_and_driver() -> TestResult<()> {
    let ws = TestWorkspace::new("pg-selection-row-policy")?;
    let mut server = ws.spawn_server(&ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    })?;
    ws.bootstrap_operator()?;
    write_application(&ws)?;
    let app = ws.lock_and_deploy_bound(ROLE, Some(OWNER))?;
    let mut owner = Principal::bind(&ws, OWNER, "sel-policy-owner").await?;
    let mut outsider = Principal::bind(&ws, OUTSIDER, "sel-policy-outsider").await?;
    let (mut operator_client, bootstrap_meta) = ws.connect_operator_grpc().await?;
    let operator_meta = {
        use v1::capability_permission::Permission;
        let compiled = riffdb_contract_compiler::compile_contract_source(&contract_source())
            .map_err(|e| format!("compile contract: {e:?}"))?;
        let mut permissions = vec![v1::CapabilityPermission {
            permission: Some(Permission::ReadContract(v1::Unit {})),
        }];
        let mut cmd_ids: Vec<u32> = compiled
            .commands()
            .iter()
            .map(|cmd| cmd.command_id().get())
            .collect();
        cmd_ids.sort_unstable();
        for stable_id in cmd_ids {
            permissions.push(v1::CapabilityPermission {
                permission: Some(Permission::ExplainCommand(v1::LineageScopedStableId {
                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                    stable_id,
                })),
            });
        }
        permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::ReadCommit(v1::Unit {})),
        });
        permissions.push(v1::CapabilityPermission {
            permission: Some(Permission::ReadProvenance(v1::Unit {})),
        });
        let created = operator_client
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: generate_request_id()?.as_bytes().to_vec(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: riffdb_client_rust::generate_capability_id()?
                        .as_bytes()
                        .to_vec(),
                    principal_id: "sel-policy-inspector".to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3_600,
                    audiences: vec![crate::support::GRPC_AUDIENCE.to_owned()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions,
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                &bootstrap_meta,
            )
            .await
            .map_err(|e| format!("create_capability inspector: {e:?}"))?;
        let Some(v1::create_capability_response::Result::Normal(normal)) = created.result else {
            return Err("expected normal capability response".into());
        };
        let Some(v1::normal_create_capability_result::Result::Created(minted)) = normal.result
        else {
            return Err("expected created inspector capability".into());
        };
        riffdb_client_rust::CallMetadata::authenticated(riffdb_client_rust::BearerCredential::new(
            &minted.token,
        )?)
        .with_database(riffdb_client_rust::DatabaseAlias::default_alias())
    };
    let (mut outsider_raw_client, outsider_raw_meta) = ws
        .connect_operator_grpc_with(&outsider.credential_path)
        .await?;

    // 1. OBL-0425-1 across gRPC, MCP, CLI, and SDK driver:
    //    Each surface gets its own pool holding [hidden slot 1, admitted slot 2].
    let obl1_pools = BTreeMap::from([
        ("cli", 8_101),
        ("driver", 8_102),
        ("grpc", 8_103),
        ("mcp", 8_104),
    ]);
    for &pool in obl1_pools.values() {
        owner
            .seed_slots(
                &app,
                OWNER,
                "SeedFirstSlots",
                "obl1-owner",
                pool,
                &[(1, HIDDEN_SECRET)],
            )
            .await?;
        outsider
            .seed_slots(
                &app,
                OUTSIDER,
                "SeedFirstSlots",
                "obl1-outsider",
                pool,
                &[(2, ADMITTED_SECRET)],
            )
            .await?;
    }
    let hidden_slot_1 = uuid_str(1);
    let admitted_slot_2 = uuid_str(2);
    let obl1_first = outsider
        .run_on_surfaces(&ws, &app, "AllocateFirst", "obl1-alloc", &obl1_pools)
        .await?;
    let obl1_replay = outsider
        .run_on_surfaces(&ws, &app, "AllocateFirst", "obl1-alloc", &obl1_pools)
        .await?;
    for (label, answers) in [
        ("OBL-0425-1 first", &obl1_first),
        ("OBL-0425-1 replay", &obl1_replay),
    ] {
        assert_surface_agreement(
            label,
            answers,
            &SurfaceDisposition::Outcome("Allocated".to_owned()),
            &[ADMITTED_SECRET, &admitted_slot_2],
            &[HIDDEN_SECRET, &hidden_slot_1],
        );
    }
    // Check persisted idempotency, commit record, and provenance on the gRPC execution.
    {
        let seq = obl1_first["grpc"]
            .grpc_commit_sequence
            .ok_or("gRPC commit sequence")?;
        let stored = outsider_raw_client
            .get_outcome(
                v1::GetOutcomeRequest {
                    request_id: generate_request_id()?.as_bytes().to_vec(),
                    contract_lineage: CONTRACT_LINEAGE.to_owned(),
                    command_name: "AllocateFirst".to_owned(),
                    idempotency_key: "obl1-alloc-grpc".to_owned(),
                    outcome_uri: None,
                },
                &outsider_raw_meta,
            )
            .await
            .map_err(|e| format!("get_outcome obl1: {e:?}"))?;
        assert!(
            matches!(stored.result, Some(v1::get_outcome_response::Result::Found(ref r))
                if r.outcome_type == "Allocated")
                && !format!("{stored:?}").contains(HIDDEN_SECRET)
        );
        let commit = operator_client
            .get_commit(
                v1::GetCommitRequest {
                    request_id: generate_request_id()?.as_bytes().to_vec(),
                    commit_sequence: seq,
                    observed_history_incarnation: None,
                },
                &operator_meta,
            )
            .await
            .map_err(|e| format!("get_commit obl1: {e:?}"))?;
        let prov = operator_client
            .trace_provenance(
                v1::TraceProvenanceRequest {
                    request_id: generate_request_id()?.as_bytes().to_vec(),
                    selector: Some(v1::ProvenanceSelection {
                        selection: Some(v1::provenance_selection::Selection::CommitSequence(seq)),
                    }),
                },
                &operator_meta,
            )
            .await
            .map_err(|e| format!("trace_provenance obl1: {e:?}"))?;
        assert!(
            matches!(commit.result, Some(v1::get_commit_response::Result::Found(ref c))
                if c.outcome.as_ref().map(|o| o.outcome_name.as_str()) == Some("Allocated")
                    && c.affected_entities.len() == 1)
                && !format!("{commit:?}").contains(HIDDEN_SECRET)
        );
        assert!(matches!(
            prov.result,
            Some(v1::trace_provenance_response::Result::Found(ref p)) if p.affected_entities.len() == 1
        ));
    }

    // 2. OBL-0425-2 across gRPC, MCP, CLI, and SDK driver:
    //    Hidden-only prefix answers NoCapacity for both mutate first and mutate any.
    let obl2_pools = BTreeMap::from([
        ("cli", 8_201),
        ("driver", 8_202),
        ("grpc", 8_203),
        ("mcp", 8_204),
    ]);
    for &pool in obl2_pools.values() {
        for seed_cmd in ["SeedFirstSlots", "SeedAnySlots"] {
            owner
                .seed_slots(
                    &app,
                    OWNER,
                    seed_cmd,
                    &format!("obl2-{seed_cmd}"),
                    pool,
                    &[(1, HIDDEN_SECRET), (2, HIDDEN_SECRET)],
                )
                .await?;
        }
    }
    for cmd in ["AllocateFirst", "AllocateAny"] {
        let first = outsider
            .run_on_surfaces(&ws, &app, cmd, &format!("obl2-{cmd}"), &obl2_pools)
            .await?;
        let replay = outsider
            .run_on_surfaces(&ws, &app, cmd, &format!("obl2-{cmd}"), &obl2_pools)
            .await?;
        for (label, answers) in [("first", &first), ("replay", &replay)] {
            assert_surface_agreement(
                &format!("OBL-0425-2 {cmd} {label}"),
                answers,
                &SurfaceDisposition::Outcome("NoCapacity".to_owned()),
                &[],
                &[HIDDEN_SECRET, &hidden_slot_1, &admitted_slot_2],
            );
        }
    }

    // 3. OBL-0425-3 across gRPC, MCP, CLI, and SDK driver:
    //    Part A: 255 hidden slots ahead of admitted slot 256 select slot 256.
    let obl3_ok_pools = BTreeMap::from([
        ("cli", 8_301),
        ("driver", 8_302),
        ("grpc", 8_303),
        ("mcp", 8_304),
    ]);
    let hidden_255: Vec<(u32, &str)> = (1u32..=255).map(|i| (i, HIDDEN_SECRET)).collect();
    for &pool in obl3_ok_pools.values() {
        owner
            .seed_slots(&app, OWNER, "SeedFirstSlots", "obl3-255", pool, &hidden_255)
            .await?;
        outsider
            .seed_slots(
                &app,
                OUTSIDER,
                "SeedFirstSlots",
                "obl3-256",
                pool,
                &[(256, ADMITTED_SECRET)],
            )
            .await?;
    }
    let admitted_slot_256 = uuid_str(256);
    let obl3_ok = outsider
        .run_on_surfaces(
            &ws,
            &app,
            "AllocateFirst",
            "obl3-under-ceiling",
            &obl3_ok_pools,
        )
        .await?;
    assert_surface_agreement(
        "OBL-0425-3 255 hidden + 1 admitted",
        &obl3_ok,
        &SurfaceDisposition::Outcome("Allocated".to_owned()),
        &[ADMITTED_SECRET, &admitted_slot_256],
        &[HIDDEN_SECRET, &hidden_slot_1],
    );

    //    Part B: 256 hidden vs 1,000 hidden with 0 admitted both end in the
    //    ResourceLimit execution failure on all 4 surfaces with no count.
    let pool_256 = 8_310u32;
    let pool_1000 = 8_311u32;
    let hidden_256: Vec<(u32, &str)> = (1u32..=256).map(|i| (i, HIDDEN_SECRET)).collect();
    let hidden_1000: Vec<(u32, &str)> = (1u32..=1_000).map(|i| (i, HIDDEN_SECRET)).collect();
    owner
        .seed_slots(
            &app,
            OWNER,
            "SeedFirstSlots",
            "obl3-ceil-256",
            pool_256,
            &hidden_256,
        )
        .await?;
    owner
        .seed_slots(
            &app,
            OWNER,
            "SeedFirstSlots",
            "obl3-ceil-1000",
            pool_1000,
            &hidden_1000,
        )
        .await?;

    let pools_256 = BTreeMap::from([
        ("cli", pool_256),
        ("driver", pool_256),
        ("grpc", pool_256),
        ("mcp", pool_256),
    ]);
    let pools_1000 = BTreeMap::from([
        ("cli", pool_1000),
        ("driver", pool_1000),
        ("grpc", pool_1000),
        ("mcp", pool_1000),
    ]);
    let fail_256 = outsider
        .run_on_surfaces(&ws, &app, "AllocateFirst", "obl3-fail-256", &pools_256)
        .await?;
    let fail_256_replay = outsider
        .run_on_surfaces(&ws, &app, "AllocateFirst", "obl3-fail-256", &pools_256)
        .await?;
    let fail_1000 = outsider
        .run_on_surfaces(&ws, &app, "AllocateFirst", "obl3-fail-1000", &pools_1000)
        .await?;
    for (label, answers) in [
        ("OBL-0425-3 256 fail", &fail_256),
        ("OBL-0425-3 256 replay", &fail_256_replay),
        ("OBL-0425-3 1000 fail", &fail_1000),
    ] {
        assert_surface_agreement(
            label,
            answers,
            &SurfaceDisposition::ExecutionFailedResourceLimit,
            &[],
            &[HIDDEN_SECRET, &hidden_slot_1, "256", "1000"],
        );
    }
    // Verify persisted ResourceLimit execution failure via raw GetOutcome.
    let persisted_fail = outsider_raw_client
        .get_outcome(
            v1::GetOutcomeRequest {
                request_id: generate_request_id()?.as_bytes().to_vec(),
                contract_lineage: CONTRACT_LINEAGE.to_owned(),
                command_name: "AllocateFirst".to_owned(),
                idempotency_key: "obl3-fail-256-grpc".to_owned(),
                outcome_uri: None,
            },
            &outsider_raw_meta,
        )
        .await
        .expect_err("persisted ceiling failure returns CommandExecutionFailed");
    let ClientError::Public(pub_err) = persisted_fail else {
        return Err(format!("expected PublicError, got {persisted_fail:?}").into());
    };
    assert_eq!(pub_err.kind(), PublicErrorKind::CommandExecutionFailed);
    assert_eq!(
        pub_err.details(),
        &PublicErrorDetails::ResourceLimit(ExecutionLimitResource::HiddenWorkCeiling)
    );

    // Verify explain output on both selectors states policy filtering and the
    // 256 inspection ceiling with zero data or count.
    for cmd_name in ["AllocateFirst", "AllocateAny"] {
        let explained = operator_client
            .explain_command(
                v1::ExplainCommandRequest {
                    request_id: generate_request_id()?.as_bytes().to_vec(),
                    contract: Some(v1::ContractSelection {
                        selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                    }),
                    command_name: cmd_name.to_owned(),
                },
                &operator_meta,
            )
            .await
            .map_err(|e| format!("explain_command {cmd_name}: {e:?}"))?;
        let Some(v1::explain_command_response::Result::Found(found)) = explained.result else {
            return Err(format!("ExplainCommand {cmd_name} not found").into());
        };
        let text = found
            .explanation
            .ok_or("missing explanation")?
            .rendered_text;
        assert!(
            text.contains("policy-filtered=update")
                && text.contains("policy-inspection-ceiling=256"),
            "{cmd_name} explain missing policy-filtered or ceiling: {text}"
        );
        assert!(!text.contains(HIDDEN_SECRET));
    }

    owner.shutdown().await?;
    outsider.shutdown().await?;
    server.shutdown()?;
    Ok(())
}
