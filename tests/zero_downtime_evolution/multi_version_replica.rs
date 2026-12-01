// req: DRV-019
//! One shared `riffdb-driverd` hosting two contract versions of the same
//! `(database, role)` with a real follower as its read replica.
//!
//! The driver host keeps one pooled connection topology for every hosted
//! application. Each hosted application verifies its own exact contract
//! identity at startup, and a query routed to the read replica must be checked
//! against the identity of the application that issued it, not against
//! whichever application verified last. Before the fix, a `v1` query answered
//! by the replica was compared with the `v2` identity and refused as
//! `RDB-PROTOCOL-0101` (invalid application response), while `v2` passed.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;

use riffdb_driver_host::{DriverResponse, DriverValue};

use super::{
    APP_ROLE, HOLD_NODE1, LINEAGE, NodeProcess, QUERY_GET_V1, V1_CONTRACT,
    bootstrap_full_operator_and_replication_token, create_node_paths, deploy_and_bind_role,
    read_server_database_id_and_incarnation, register_follower_cli, sdk_workers,
    stage_zde_application, wait_for_follower_caught_up, write_follower_toml,
    write_node_client_toml, write_primary_toml,
};
use crate::support::{DeployedApp, RunningDriverHost, TestResult, TestWorkspace, uuid_str};

/// `v2` adds one optional field, so it deploys over `v1` without a migration
/// and `v1` stays inside the serving window.
const V2_CONTRACT: &str = r#"
contract ZdeSuite version 2 {
  entity Account {
    key (org_id: uuid, account_id: uuid)
    field balance: i64
    field label: string<64>
    field note: optional<string<64>>
    index by_org_label (org_id, label, account_id) cover (balance)
  }

  aggregate Accounts {
    root Account
    partition_by org_id
    conflict_key (org_id, account_id)
    invariant non_negative_balance: balance >= 0
  }

  event AccountUpdated {
    partition_by (org_id)
    org_id: uuid
    account_id: uuid
    balance: i64
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input balance: i64
    input label: string<64>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.balance = balance
    set account.label = label
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
    }
    return Opened { balance: account.balance }
  }

  command CreditAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input delta: i64
    idempotency_key req_key
    mutate Account(org_id, account_id) as account
      else AccountMissing {}
    set account.balance = account.balance + delta
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
    }
    return Credited { balance: account.balance }
  }
}
"#;

const QUERY_GET_V2: &str = r#"
query GetAccount($org_id: Account.org_id, $account_id: Account.account_id) {
  one account from Account
    where org_id == $org_id && account_id == $account_id
    else NotFound
  return Found {
    account: account {
      org_id
      account_id
      balance
      label
      note
    }
  }
  outcomes Found | NotFound
}
"#;

// req: DRV-019
pub(super) async fn test_shared_driver_routes_each_version_to_the_read_replica() -> TestResult<()> {
    let ws = TestWorkspace::new("zde6")?;
    let primary = create_node_paths(&ws, "mv0")?;
    let follower = create_node_paths(&ws, "mv1")?;
    write_primary_toml(&ws, &primary)?;
    let mut primary_proc = NodeProcess::spawn(&primary.server_config_path, primary.grpc_port)?;
    let (op_cred, repl_cred) = bootstrap_full_operator_and_replication_token(&ws, &primary)?;
    let (db_uuid, _, incarnation) =
        read_server_database_id_and_incarnation(&ws, &primary, &op_cred).await?;
    assert_eq!(incarnation, 1);

    // v1, then v2 over v1's lock: both stay deployed and served.
    stage_zde_application(
        &ws,
        &primary.client_config_path,
        1,
        V1_CONTRACT,
        QUERY_GET_V1,
        None,
    )?;
    let (app_v1, _) = deploy_and_bind_role(&ws, &primary, "mv-v1.cred")?;
    let v1_dir = ws.root().join("mv-v1-artifacts");
    sdk_workers::preserve_v1_sdk_artifacts(&ws.app_dir, &v1_dir)?;
    stage_zde_application(
        &ws,
        &primary.client_config_path,
        2,
        V2_CONTRACT,
        QUERY_GET_V2,
        None,
    )?;
    let (app_v2, _) = deploy_and_bind_role(&ws, &primary, "mv-v2.cred")?;

    register_follower_cli(&primary.client_config_path, &db_uuid, 1, 1, HOLD_NODE1)?;
    write_follower_toml(
        &ws,
        &follower,
        primary.grpc_port,
        &repl_cred,
        &db_uuid,
        1,
        1,
        HOLD_NODE1,
    )?;
    write_node_client_toml(
        &ws,
        &follower.client_config_path,
        follower.grpc_port,
        Some(&op_cred),
    )?;
    let mut follower_proc = NodeProcess::spawn(&follower.server_config_path, follower.grpc_port)?;

    // The evaluated shape: v1 and v2 of one (database, role) in one driverd,
    // with the follower as both standby and read replica.
    let follower_endpoint =
        serde_json::to_string(&[format!("https://127.0.0.1:{}", follower.grpc_port)])?;
    let driver_sock = ws.root().join("mv-driver.sock");
    let driver_toml = ws.root().join("mv-driver.toml");
    let application = |lock: &std::path::Path, dir: &std::path::Path, cred: &std::path::Path| {
        format!(
            "[[applications]]\nlock_file = {:?}\nmanifest_file = {:?}\noperation_catalog_file = {:?}\ndatabase = \"default\"\nrole = {APP_ROLE:?}\ncredential_file = {:?}\n\n",
            lock,
            dir.join("generated/riffdb.application.exact.json"),
            dir.join("generated/mcp/tools.json"),
            cred,
        )
    };
    let driver_cfg = format!(
        "[driver]\nsocket = {:?}\n\n{}{}[remote]\nendpoint = \"https://127.0.0.1:{}\"\nstandby_endpoints = {follower_endpoint}\nread_replica_endpoints = {follower_endpoint}\ntls_trust_root = {:?}\ntls_server_name = \"127.0.0.1\"\npool_connections = 2\nstreams_per_connection = 32\n",
        driver_sock,
        application(
            &v1_dir.join("riffdb.application.lock.json"),
            &v1_dir,
            &app_v1.role_credential_path,
        ),
        application(
            &ws.app_dir.join("riffdb.application.lock.json"),
            &ws.app_dir,
            &app_v2.role_credential_path,
        ),
        primary.grpc_port,
        ws.ca_cert_path,
    );
    fs::write(&driver_toml, driver_cfg)?;
    fs::set_permissions(&driver_toml, fs::Permissions::from_mode(0o600))?;
    let mut driver = RunningDriverHost::spawn(&driver_toml, driver_sock).await?;

    let org = 600_u32;
    for (app, version, account) in [(&app_v1, 1, org + 1), (&app_v2, 2, org + 2)] {
        let request = app.driver_command_request(
            "OpenAccount",
            BTreeMap::from([
                (
                    "req_key".to_owned(),
                    DriverValue::String(format!("mv-open-{version}")),
                ),
                ("org_id".to_owned(), DriverValue::Uuid(uuid_str(org))),
                (
                    "account_id".to_owned(),
                    DriverValue::Uuid(uuid_str(account)),
                ),
                ("balance".to_owned(), DriverValue::I64("100".to_owned())),
                (
                    "label".to_owned(),
                    DriverValue::String(format!("mv-{version}")),
                ),
            ]),
            3,
        )?;
        let mut conn = driver.connect(APP_ROLE).await?;
        let (response, _) = conn
            .invoke(
                LINEAGE,
                version,
                Some(&app.contract_bundle_hex),
                request,
                true,
            )
            .await
            .map_err(|e| format!("v{version} OpenAccount failed: {:?}", e.kind))?;
        assert!(
            matches!(response, DriverResponse::Result { .. }),
            "v{version} OpenAccount: {response:?}"
        );
    }
    // Every routed read below lands on a follower that already holds the rows.
    wait_for_follower_caught_up(
        "mv-follower",
        &primary.client_config_path,
        &follower.client_config_path,
        "1",
    )
    .await?;

    // Both versions read both rows through the replica-first route.
    let apps = [(&app_v1, 1), (&app_v2, 2)];
    query_each(&driver, &apps, org).await?;

    // With the primary stopped, only the replica can answer: each version's
    // read is served and validated there under its own identity.
    primary_proc.shutdown()?;
    query_each(&driver, &apps, org).await?;

    driver.shutdown().await?;
    follower_proc.shutdown()?;
    Ok(())
}

/// Reads both accounts once per hosted version, each on a fresh socket
/// session pinned to that version.
async fn query_each(
    driver: &RunningDriverHost,
    apps: &[(&DeployedApp, u64)],
    org: u32,
) -> TestResult<()> {
    for &(app, version) in apps {
        for account in [org + 1, org + 2] {
            let request = app.driver_query_request(
                "GetAccount",
                BTreeMap::from([
                    ("org_id".to_owned(), DriverValue::Uuid(uuid_str(org))),
                    (
                        "account_id".to_owned(),
                        DriverValue::Uuid(uuid_str(account)),
                    ),
                ]),
                None,
                None,
            )?;
            let mut conn = driver.connect(APP_ROLE).await?;
            let (response, _) = conn
                .invoke(
                    LINEAGE,
                    version,
                    Some(&app.contract_bundle_hex),
                    request,
                    false,
                )
                .await
                .map_err(|e| {
                    format!(
                        "v{version} GetAccount({account}) failed: {} {:?}",
                        e.kind, e.details
                    )
                })?;
            match &response {
                DriverResponse::Result {
                    value: DriverValue::Record(fields),
                    ..
                } if fields.get("outcome") == Some(&DriverValue::Enum("Found".to_owned())) => {}
                other => {
                    return Err(
                        format!("v{version} GetAccount({account}) returned {other:?}").into(),
                    );
                }
            }
        }
    }
    Ok(())
}
