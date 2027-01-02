// req: RQL-004, RQL-008, QRY-001
//! Public-boundary regression for streaming covered aggregates with `having`
//! and no explicit `order by`: canonical group-key ordering (`false`, `true`)
//! MUST hold identically with and without `having`.

use std::collections::BTreeMap;
use std::fs;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationValue, AttemptBudget, NamedQuery,
    QueryOptions,
};

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, ServerOptions, TestResult, TestWorkspace, app_uuid,
};

const APP_ROLE: &str = "AggOrderRole";

fn contract_source() -> String {
    format!(
        r#"contract {CONTRACT_LINEAGE} version {CONTRACT_VERSION} {{
  entity FlagEvent {{
    key (org_id: uuid, seq: u64)
    field payload: bool
    index by_org_seq_cover (org_id, seq) cover (payload)
  }}

  aggregate FlagRoot {{
    root FlagEvent
    partition_by org_id
    conflict_key (org_id, seq)
  }}

  command PutFlag {{
    input idempotency_key: string<128>
    input org_id: uuid
    input seq: u64
    input payload: bool
    idempotency_key idempotency_key
    create FlagEvent(org_id, seq) as row else Exists {{}}
    set row.payload = payload
    return Created {{ seq: row.seq }}
  }}
}}
"#
    )
}

const QUERY_GROUP_ONLY: &str = r#"
query GroupFlags($org_id: FlagEvent.org_id) {
    many rows from FlagEvent
        where org_id == $org_id
        order by seq asc
        take 25
    aggregate by_payload from rows {
        group by payload
        count() as n
        take 10
    }
    return Found {
        by_payload: by_payload { payload n }
    }
    outcomes Found
}
"#;

const QUERY_GROUP_HAVING: &str = r#"
query GroupFlagsHaving($org_id: FlagEvent.org_id) {
    many rows from FlagEvent
        where org_id == $org_id
        order by seq asc
        take 25
    aggregate by_payload from rows {
        group by payload
        count() as n
        having n >= 1
        take 10
    }
    return Found {
        by_payload: by_payload { payload n }
    }
    outcomes Found
}
"#;

fn extract_payload_order(result: &riffdb_client_rust::NamedQueryResult) -> TestResult<Vec<bool>> {
    let field = result
        .fields
        .get("by_payload")
        .ok_or("missing by_payload aggregate field")?;
    let mut order = Vec::with_capacity(field.records.len());
    for row in &field.records {
        let Some(ApplicationValue::Bool(flag)) = row.fields.get("payload") else {
            return Err(format!("missing bool payload in row: {:?}", row.fields).into());
        };
        order.push(*flag);
    }
    Ok(order)
}

pub(crate) async fn run() -> TestResult<()> {
    let ws = TestWorkspace::new("streaming-aggregate-order")?;
    fs::create_dir_all(ws.app_dir.join("riffdb/queries"))?;
    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_source())?;
    fs::write(
        ws.app_dir.join("riffdb/queries/group_flags.riffq"),
        QUERY_GROUP_ONLY,
    )?;
    fs::write(
        ws.app_dir.join("riffdb/queries/group_flags_having.riffq"),
        QUERY_GROUP_HAVING,
    )?;
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v5",
        "application": "public-guarantees-streaming-agg-order",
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
                "name": "agg_order",
                "version": 1,
                "queries": [
                    { "name": "GroupFlags", "source": "riffdb/queries/group_flags.riffq" },
                    { "name": "GroupFlagsHaving", "source": "riffdb/queries/group_flags_having.riffq" }
                ]
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": APP_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GroupFlags", "GroupFlagsHaving"],
                "commands": ["PutFlag"],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": []
            }
        ],
        "seed_inputs": []
    });
    fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;

    let mut server = ws.spawn_server(&ServerOptions::default())?;
    ws.bootstrap_operator()?;
    let deployed = ws.lock_and_deploy_written(APP_ROLE)?;
    let app_cred = ws.bind_role_credential(APP_ROLE, "agg-order-agent", "app.cred")?;
    let (mut client, metadata) = ws.connect_app_client(&app_cred).await?;
    let attempts = AttemptBudget::new(3).ok_or("attempt budget")?;

    // Insert seq=1 with payload=true BEFORE seq=2 with payload=false so index
    // encounter order (true, false) differs from canonical group-key order (false, true).
    let org_id = app_uuid(9101);
    for (seq, payload) in [(1_u64, true), (2_u64, false)] {
        let cmd = ApplicationCommand::new(
            "PutFlag",
            Some(CONTRACT_VERSION),
            BTreeMap::from([
                (
                    "idempotency_key".to_owned(),
                    ApplicationValue::String(format!("flag-{seq}")),
                ),
                ("org_id".to_owned(), org_id.clone()),
                ("seq".to_owned(), ApplicationValue::U64(seq)),
                ("payload".to_owned(), ApplicationValue::Bool(payload)),
            ]),
        )?;
        let res = client.execute_command(cmd, attempts, &metadata).await?;
        assert_eq!(res.outcome.as_deref(), Some("Created"));
    }

    let contract = ApplicationContract::Exact {
        lineage: CONTRACT_LINEAGE.to_owned(),
        version: CONTRACT_VERSION,
        bundle_hash: Some(deployed.contract_bundle_hash),
    };
    let params = BTreeMap::from([("org_id".to_owned(), org_id)]);

    let without_having = client
        .execute_named_query(
            NamedQuery::new(
                contract.clone(),
                "GroupFlags",
                Some(deployed.query_module_hash),
                params.clone(),
                None,
            )?
            .with_options(QueryOptions::new().at_least_admission_head())?,
            &metadata,
        )
        .await?;
    let with_having = client
        .execute_named_query(
            NamedQuery::new(
                contract,
                "GroupFlagsHaving",
                Some(deployed.query_module_hash),
                params,
                None,
            )?
            .with_options(QueryOptions::new().at_least_admission_head())?,
            &metadata,
        )
        .await?;

    server.shutdown()?;

    let order_plain = extract_payload_order(&without_having)?;
    let order_having = extract_payload_order(&with_having)?;
    assert_eq!(
        order_plain,
        vec![false, true],
        "expected canonical group order [false, true] without having"
    );
    assert_eq!(
        order_having,
        vec![false, true],
        "streaming covered aggregate with having and no order by must preserve canonical group order [false, true], got {order_having:?}"
    );
    Ok(())
}
