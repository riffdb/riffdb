// req: RAP-007, RAP-008, RAP-011
//! ADR-0424 OBL-0424-6: a command's row policy gives one answer on every
//! public surface. One application role names the `Ownership` and
//! `ItemAccess` row policies; an owner and an outsider are bound to it. The
//! OBL-0424-1 to 3 fixtures (a read-only `read` binding, a `read` binding in
//! a mutating command, and a rejection after a hidden `mutate` binding) run
//! through verified-TLS gRPC (`StableApplicationClient`), the hosted MCP
//! command tool, the `riffdb` CLI and the `riffdb-driverd` SDK driver against
//! one real `riffdbd` under group durability. Every surface gives the
//! outsider the absence outcome without the hidden row's fields, and the
//! owner its own row.

use std::collections::BTreeMap;
use std::path::PathBuf;

use riffdb_client_rust::{ApplicationUuid, ApplicationValue};
use riffdb_driver_host::{DriverResponse, DriverValue};
use serde_json::Value;

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, CommitProfile, DeployedApp, McpSession, ServerOptions,
    TestResult, TestWorkspace, execute_driver_command, execute_grpc_command, run_cli, uuid_str,
};

const ROLE: &str = "RowPolicyRole";
const OWNER: &str = "018f0000-0000-7000-8000-000000000201";
const OUTSIDER: &str = "018f0000-0000-7000-8000-000000000202";
const SECRET: &str = "owner-only-secret";
const ORG: u32 = 6_100;
const DOCUMENT: u32 = 6_101;
const MISSING_DOCUMENT: u32 = 6_199;
const HIDDEN_ITEM: u32 = 6_201;
const ITEM_AVAILABLE: i64 = 5_417;

fn contract_source() -> String {
    format!(
        r#"contract {CONTRACT_LINEAGE} version {CONTRACT_VERSION} {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field owner_id: uuid
    field secret: string<64>
  }}
  entity Marker {{
    key (org_id: uuid, marker_id: uuid)
    field seen: bool
  }}
  entity Item {{
    key (org_id: uuid, item_id: uuid)
    field owner_id: uuid
    field available: i64
  }}
  aggregate Documents {{
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }}
  aggregate Markers {{
    root Marker
    partition_by org_id
    conflict_key (org_id, marker_id)
  }}
  aggregate Items {{
    root Item
    partition_by org_id
    conflict_key (org_id, item_id)
  }}
  row policy Ownership on Document {{
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
  }}
  row policy ItemAccess on Item {{
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }}
  command CreateDocument {{
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    input secret: string<64>
    idempotency_key request_key
    create Document(org_id, doc_id) as stored else Exists {{}}
    set stored.owner_id = owner_id
    set stored.secret = secret
    return Created {{}}
  }}
  command PeekDocument {{
    input org_id: uuid
    input doc_id: uuid
    read Document(org_id, doc_id) as doc else Missing {{}}
    return Peeked {{ secret: doc.secret }}
  }}
  command MarkDocumentSeen {{
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input marker_id: uuid
    idempotency_key request_key
    read Document(org_id, doc_id) as doc else Missing {{}}
    create Marker(org_id, marker_id) as marker else MarkerExists {{}}
    set marker.seen = true
    return Marked {{ secret: doc.secret }}
  }}
  command CreateItem {{
    input request_key: string<128>
    input org_id: uuid
    input item_id: uuid
    input owner_id: uuid
    input available: i64
    idempotency_key request_key
    create Item(org_id, item_id) as item else ItemExists {{}}
    set item.owner_id = owner_id
    set item.available = available
    return ItemCreated {{}}
  }}
  command TakeItem {{
    input request_key: string<128>
    input org_id: uuid
    input item_id: uuid
    input quantity: i64
    idempotency_key request_key
    mutate Item(org_id, item_id) as item else NoItem {{}}
    require in_stock: item.available >= quantity else OutOfStock {{ available: item.available }}
    set item.available = item.available - quantity
    return Taken {{ available: item.available }}
  }}
}}
"#
    )
}

const QUERY_GET_MARKER: &str = r#"
query GetMarker(
    $org_id: Marker.org_id,
    $marker_id: Marker.marker_id,
) {
    one marker from Marker
        where org_id == $org_id && marker_id == $marker_id
        else NotFound

    return Found {
        marker: marker {
            org_id
            marker_id
            seen
        }
    }
    outcomes Found | NotFound
}
"#;

fn write_application(ws: &TestWorkspace) -> TestResult<()> {
    std::fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_source())?;
    std::fs::write(
        ws.app_dir.join("riffdb/queries/get_marker.riffq"),
        QUERY_GET_MARKER,
    )?;
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "public-guarantees-row-policy",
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
                "name": "row_policy_queries",
                "version": 1,
                "queries": [
                    { "name": "GetMarker", "source": "riffdb/queries/get_marker.riffq" }
                ]
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetMarker"],
                "commands": [
                    "CreateDocument",
                    "CreateItem",
                    "MarkDocumentSeen",
                    "PeekDocument",
                    "TakeItem"
                ],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": [],
                "row_policies": ["ItemAccess", "Ownership"]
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

/// One command input, rendered for each surface.
#[derive(Clone)]
enum Input {
    Uuid(String),
    Text(String),
    I64(i64),
}

impl Input {
    fn application(&self) -> TestResult<ApplicationValue> {
        Ok(match self {
            Self::Uuid(text) => ApplicationValue::Uuid(ApplicationUuid::from_text(text)?),
            Self::Text(text) => ApplicationValue::String(text.clone()),
            Self::I64(value) => ApplicationValue::I64(*value),
        })
    }

    fn driver(&self) -> DriverValue {
        match self {
            Self::Uuid(text) => DriverValue::Uuid(text.clone()),
            Self::Text(text) => DriverValue::String(text.clone()),
            Self::I64(value) => DriverValue::I64(value.to_string()),
        }
    }

    fn json(&self) -> Value {
        match self {
            Self::Uuid(text) | Self::Text(text) => Value::String(text.clone()),
            Self::I64(value) => Value::from(*value),
        }
    }
}

type Inputs = Vec<(&'static str, Input)>;

fn uuid(index: u32) -> Input {
    Input::Uuid(uuid_str(index))
}

fn text(value: &str) -> Input {
    Input::Text(value.to_owned())
}

/// Everything one surface released for one command: the outcome name and
/// the full rendered response, searched for hidden field values.
struct Answer {
    outcome: String,
    rendered: String,
}

/// One principal's four surfaces.
struct Principal {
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
            client_config,
            grpc,
            mcp,
            driver,
        })
    }

    /// Runs one command on every surface, keying each mutating attempt with
    /// `key` plus the surface name so no surface replays another's outcome.
    async fn run_everywhere(
        &mut self,
        ws: &TestWorkspace,
        app: &DeployedApp,
        command: &str,
        key: Option<&str>,
        inputs: &Inputs,
    ) -> TestResult<BTreeMap<&'static str, Answer>> {
        let keyed = |surface: &str| {
            let mut inputs = inputs.clone();
            if let Some(key) = key {
                inputs.push(("request_key", text(&format!("{key}-{surface}"))));
            }
            inputs
        };
        let mut answers = BTreeMap::new();

        let grpc_inputs = keyed("grpc")
            .into_iter()
            .map(|(name, value)| Ok((name.to_owned(), value.application()?)))
            .collect::<TestResult<BTreeMap<_, _>>>()?;
        let (client, metadata) = &mut self.grpc;
        let grpc = execute_grpc_command(
            client,
            metadata,
            app.build_grpc_command(command, grpc_inputs)?,
            3,
        )
        .await
        .map_err(|error| format!("{command} over gRPC failed: {error:?}"))?;
        answers.insert(
            "grpc",
            Answer {
                outcome: grpc.outcome.clone().ok_or("gRPC result has no outcome")?,
                rendered: format!("{:?}", grpc.outcome_value),
            },
        );

        let mcp_arguments = keyed("mcp")
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.json()))
            .collect::<serde_json::Map<_, _>>();
        let mcp = self
            .mcp
            .call_tool(&app.mcp_tool_name(command)?, Value::Object(mcp_arguments))?;
        if mcp["result"]["isError"].as_bool() != Some(false) {
            return Err(format!("{command} over MCP failed: {mcp}").into());
        }
        answers.insert(
            "mcp",
            Answer {
                outcome: outcome_name(&mcp["result"]["structuredContent"]["outcome"])
                    .ok_or_else(|| format!("MCP result has no outcome: {mcp}"))?,
                rendered: mcp.to_string(),
            },
        );

        let cli_input = keyed("cli")
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.json()))
            .collect::<serde_json::Map<_, _>>();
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
                Value::Object(cli_input).to_string().into(),
            ],
            Some(&ws.app_dir),
        )?;
        let cli_stdout = String::from_utf8_lossy(&cli.stdout).into_owned();
        if !cli.status.success() {
            return Err(format!(
                "{command} over the CLI failed: {cli_stdout}{}",
                String::from_utf8_lossy(&cli.stderr)
            )
            .into());
        }
        let cli_json: Value = serde_json::from_str(&cli_stdout)?;
        answers.insert(
            "cli",
            Answer {
                outcome: find_outcome(&cli_json)
                    .ok_or_else(|| format!("CLI result has no outcome: {cli_json}"))?,
                rendered: cli_stdout,
            },
        );

        let driver_inputs = keyed("driver")
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.driver()))
            .collect::<BTreeMap<_, _>>();
        let mut socket = self.driver.connect(ROLE).await?;
        let driver = execute_driver_command(&mut socket, app, command, driver_inputs, 3)
            .await
            .map_err(|error| {
                format!(
                    "{command} over the driver failed: {:?} {:?}",
                    error.kind, error.details
                )
            })?;
        let DriverResponse::Result {
            value: DriverValue::Record(top),
            ..
        } = &driver
        else {
            return Err(format!("unexpected driver response: {driver:?}").into());
        };
        let Some(DriverValue::Enum(outcome)) = top.get("outcome") else {
            return Err(format!("driver result has no outcome: {top:?}").into());
        };
        answers.insert(
            "driver",
            Answer {
                outcome: outcome.clone(),
                rendered: format!("{driver:?}"),
            },
        );
        Ok(answers)
    }

    async fn shutdown(mut self) -> TestResult<()> {
        self.driver.shutdown().await
    }
}

/// An outcome rendered as its name, as `{ "outcome_name": name, ... }` (CLI)
/// or as `{ "type": name, ... }` (MCP).
fn outcome_name(value: &Value) -> Option<String> {
    value
        .as_str()
        .or_else(|| value.get("outcome_name").and_then(Value::as_str))
        .or_else(|| value.get("type").and_then(Value::as_str))
        .map(str::to_owned)
}

/// The first `outcome_type` (read-only) or `outcome` anywhere in a CLI JSON document.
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

/// Asserts every surface answered `expected` and that the hidden value
/// appears in no response, or in every response when `released`.
fn assert_agreement(
    context: &str,
    answers: &BTreeMap<&'static str, Answer>,
    expected: &str,
    hidden_value: &str,
    released: bool,
) {
    assert_eq!(
        answers.keys().copied().collect::<Vec<_>>(),
        ["cli", "driver", "grpc", "mcp"],
        "{context}: every surface answered"
    );
    for (surface, answer) in answers {
        assert_eq!(
            answer.outcome, expected,
            "{context}: {surface} disagrees with the other surfaces: {}",
            answer.rendered
        );
        assert_eq!(
            answer.rendered.contains(hidden_value),
            released,
            "{context}: {surface} released {hidden_value:?} = {released} expected: {}",
            answer.rendered
        );
    }
}

pub(crate) async fn run() -> TestResult<()> {
    command_row_policy_agrees_across_grpc_mcp_cli_and_driver().await
}

// req: RAP-007, RAP-008, RAP-011
async fn command_row_policy_agrees_across_grpc_mcp_cli_and_driver() -> TestResult<()> {
    let ws = TestWorkspace::new("pg-command-row-policy")?;
    let mut server = ws.spawn_server(&ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    })?;
    ws.bootstrap_operator()?;
    write_application(&ws)?;
    let app = ws.lock_and_deploy_bound(ROLE, Some(OWNER))?;
    let mut owner = Principal::bind(&ws, OWNER, "row-policy-owner").await?;
    let mut outsider = Principal::bind(&ws, OUTSIDER, "row-policy-outsider").await?;

    // The owner's rows, written once over gRPC.
    {
        let (client, metadata) = &mut owner.grpc;
        let created = execute_grpc_command(
            client,
            metadata,
            app.build_grpc_command(
                "CreateDocument",
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        text("owner-document").application()?,
                    ),
                    ("org_id".to_owned(), uuid(ORG).application()?),
                    ("doc_id".to_owned(), uuid(DOCUMENT).application()?),
                    (
                        "owner_id".to_owned(),
                        Input::Uuid(OWNER.to_owned()).application()?,
                    ),
                    ("secret".to_owned(), text(SECRET).application()?),
                ]),
            )?,
            3,
        )
        .await
        .map_err(|error| format!("CreateDocument failed: {error:?}"))?;
        assert_eq!(created.outcome.as_deref(), Some("Created"));
        let item = execute_grpc_command(
            client,
            metadata,
            app.build_grpc_command(
                "CreateItem",
                BTreeMap::from([
                    ("request_key".to_owned(), text("owner-item").application()?),
                    ("org_id".to_owned(), uuid(ORG).application()?),
                    ("item_id".to_owned(), uuid(HIDDEN_ITEM).application()?),
                    (
                        "owner_id".to_owned(),
                        Input::Uuid(OWNER.to_owned()).application()?,
                    ),
                    (
                        "available".to_owned(),
                        Input::I64(ITEM_AVAILABLE).application()?,
                    ),
                ]),
            )?,
            3,
        )
        .await
        .map_err(|error| format!("CreateItem failed: {error:?}"))?;
        assert_eq!(item.outcome.as_deref(), Some("ItemCreated"));
    }

    let peek = |doc| -> Inputs { vec![("org_id", uuid(ORG)), ("doc_id", uuid(doc))] };

    // OBL-0424-1: a read-only `read` binding. The outsider's hidden row and a
    // missing key give the same absence outcome on every surface.
    let hidden = outsider
        .run_everywhere(&ws, &app, "PeekDocument", None, &peek(DOCUMENT))
        .await?;
    assert_agreement("read-only hidden row", &hidden, "Missing", SECRET, false);
    let missing = outsider
        .run_everywhere(&ws, &app, "PeekDocument", None, &peek(MISSING_DOCUMENT))
        .await?;
    assert_agreement("read-only missing row", &missing, "Missing", SECRET, false);
    let visible = owner
        .run_everywhere(&ws, &app, "PeekDocument", None, &peek(DOCUMENT))
        .await?;
    assert_agreement("read-only owner row", &visible, "Peeked", SECRET, true);

    // OBL-0424-2: a `read` binding inside a mutating command.
    let mark = |marker| -> Inputs {
        vec![
            ("org_id", uuid(ORG)),
            ("doc_id", uuid(DOCUMENT)),
            ("marker_id", uuid(marker)),
        ]
    };
    let marked = outsider
        .run_everywhere(
            &ws,
            &app,
            "MarkDocumentSeen",
            Some("outsider-mark"),
            &mark(6_301),
        )
        .await?;
    assert_agreement("mutating hidden row", &marked, "Missing", SECRET, false);

    // OBL-0424-3: a rejection after a hidden `mutate` binding carries the
    // row's field in its outcome; the outsider gets the absence outcome and
    // the owner the rejection with its value.
    let take: Inputs = vec![
        ("org_id", uuid(ORG)),
        ("item_id", uuid(HIDDEN_ITEM)),
        ("quantity", Input::I64(ITEM_AVAILABLE + 1)),
    ];
    let available = ITEM_AVAILABLE.to_string();
    let rejected = outsider
        .run_everywhere(&ws, &app, "TakeItem", Some("outsider-take"), &take)
        .await?;
    assert_agreement(
        "rejection after hidden mutate",
        &rejected,
        "NoItem",
        &available,
        false,
    );
    let owner_rejected = owner
        .run_everywhere(&ws, &app, "TakeItem", Some("owner-take"), &take)
        .await?;
    assert_agreement(
        "owner rejection",
        &owner_rejected,
        "OutOfStock",
        &available,
        true,
    );

    owner.shutdown().await?;
    outsider.shutdown().await?;
    server.shutdown()?;
    Ok(())
}
