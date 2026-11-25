//! The application, server and capability fixtures the multi-version
//! coexistence proof and the saga authority boundary share, each run in its
//! own test binary.

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use base64::Engine as _;
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommandResult, ApplicationContract,
    ApplicationEventConsumer, ApplicationReactiveOperation, ApplicationValue, NamedQuery,
    QueryOptions, v1,
};
use riffdb_errors::{ApplicationErrorCode, PublicErrorKind};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use riffdb_types::{AggregateTypeId, PartitionKeyBuilder};
use serde_json::Value;

use super::support::{
    ALLOWED_MCP_ORIGIN, GRPC_AUDIENCE, SERVER_CHILD_ENV, ServerOptions, TestResult, TestWorkspace,
    app_uuid, decode_hex_32, require_cli_success, run_cli, uuid_str,
};

use super::saga_step_barrier;

pub(crate) const LINEAGE: &str = "CoexistenceSuite";
pub(crate) const APP_ROLE: &str = "CoexistenceRole";
pub(crate) const LIVE_STREAM_TIMEOUT: Duration = Duration::from_secs(15);

pub(crate) const V1_CONTRACT: &str = r#"
contract CoexistenceSuite version 1 {
  enum AccountState {
    Open,
    Frozen,
  }

  entity Account {
    key (org_id: uuid, account_id: uuid)
    field balance: i64
    field label: string<64>
    field state: AccountState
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
    input state: AccountState
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.balance = balance
    set account.label = label
    set account.state = state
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

  role OrderOrchestrator {
    commands (
      CreditAccount
    )
  }

  saga CrossOrgCredit {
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
      compensate CreditAccount(req_a, org_a, account_a, delta_a)
      on Credited (effectful) => next credit_b
      on AccountMissing (no_effect) => abort MissingAccountA {}
    }

    step credit_b {
      command CreditAccount(req_b, org_b, account_b, delta_b)
      on Credited (effectful) => complete CompletedBoth { balance_b: credit_b.balance }
      on AccountMissing (no_effect) => compensate MissingAccountB {}
    }
  }
}
"#;

pub(crate) const V2_CONTRACT: &str = r#"
contract CoexistenceSuite version 2 {
  enum AccountState {
    Open,
    Frozen,
  }

  entity Account {
    key (org_id: uuid, account_id: uuid)
    field balance: i64
    field label: string<64>
    field state: AccountState
    field tier_code: i64
    field v2_memo: optional<string<64>>
    index by_org_label (org_id, label, account_id) cover (balance)
    unique by_org_label_unique (org_id, label)
    invariant bounded_tier_code: tier_code <= 10000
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
    v2_tag: optional<string<64>>
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input balance: i64
    input label: string<64>
    input state: AccountState
    input v2_memo: optional<string<64>>
    idempotency_key req_key
    create Account(org_id, account_id) as account
      else AlreadyOpen {}
    set account.balance = balance
    set account.label = label
    set account.state = state
    set account.tier_code = balance + 10
    set account.v2_memo = v2_memo
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
      v2_tag: v2_memo,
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
    set account.tier_code = account.tier_code + delta
    emit AccountUpdated {
      org_id: org_id,
      account_id: account_id,
      balance: account.balance,
      v2_tag: null,
    }
    return Credited { balance: account.balance }
  }

  role OrderOrchestrator {
    commands (
      CreditAccount
    )
  }

  saga CrossOrgCredit {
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
      compensate CreditAccount(req_a, org_a, account_a, delta_a)
      on Credited (effectful) => next credit_b
      on AccountMissing (no_effect) => abort MissingAccountA {}
    }

    step credit_b {
      command CreditAccount(req_b, org_b, account_b, delta_b)
      on Credited (effectful) => complete CompletedBoth { balance_b: credit_b.balance }
      on AccountMissing (no_effect) => compensate MissingAccountB {}
    }
  }
}
"#;

pub(crate) const V1_TO_V2_MIGRATION: &str = r#"
migration CoexistenceSuite from 1 to 2 {
  transform Account {
    set tier_code = old.balance + 10
  }
}
"#;

pub(crate) const V3_CONTRACT: &str = r#"
contract CoexistenceSuite version 3 {
  enum AccountState {
    Active,
    Frozen,
  }

  entity LedgerAccount {
    key (org_id: uuid, account_id: uuid)
    field balance: i64
    field account_name: string<64>
    field state: AccountState
    field tier_code: i64
    field v2_memo: optional<string<64>>
    index by_org_label (org_id, account_name, account_id) cover (balance)
    unique by_org_label_unique (org_id, account_name)
    invariant bounded_tier_code: tier_code <= 10000
  }

  aggregate Accounts {
    root LedgerAccount
    partition_by org_id
    conflict_key (org_id, account_id)
    invariant non_negative_balance: balance >= 0
  }

  event LedgerAccountChanged {
    partition_by (org_id)
    org_id: uuid
    account_id: uuid
    updated_balance: i64
    v2_tag: optional<string<64>>
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input balance: i64
    input account_name: string<64>
    input state: AccountState
    input v2_memo: optional<string<64>>
    idempotency_key req_key
    create LedgerAccount(org_id, account_id) as account
      else AlreadyOpen {}
    set account.balance = balance
    set account.account_name = account_name
    set account.state = state
    set account.tier_code = balance + 10
    set account.v2_memo = v2_memo
    emit LedgerAccountChanged {
      org_id: org_id,
      account_id: account_id,
      updated_balance: account.balance,
      v2_tag: v2_memo,
    }
    return Opened { balance: account.balance }
  }

  command AdjustAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input adjustment: i64
    idempotency_key req_key
    mutate LedgerAccount(org_id, account_id) as account
      else AccountMissing {}
    set account.balance = account.balance + adjustment
    set account.tier_code = account.tier_code + adjustment
    emit LedgerAccountChanged {
      org_id: org_id,
      account_id: account_id,
      updated_balance: account.balance,
      v2_tag: null,
    }
    return Adjusted { updated_balance: account.balance }
  }

  role OrderOrchestrator {
    commands (
      AdjustAccount
    )
  }

  saga CrossOrgCredit {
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
      command AdjustAccount(req_a, org_a, account_a, delta_a)
      compensate AdjustAccount(req_a, org_a, account_a, delta_a)
      on Adjusted (effectful) => next credit_b
      on AccountMissing (no_effect) => abort MissingAccountA {}
    }

    step credit_b {
      command AdjustAccount(req_b, org_b, account_b, delta_b)
      on Adjusted (effectful) => complete CompletedBoth { balance_b: credit_b.updated_balance }
      on AccountMissing (no_effect) => compensate MissingAccountB {}
    }
  }
}
"#;

pub(crate) const V2_TO_V3_MIGRATION: &str = r#"
migration CoexistenceSuite from 2 to 3 {
  rename variant AccountState.Open to Active
  rename entity Account to LedgerAccount
  rename field Account.label to account_name
  rename field OpenAccount.label to account_name
  rename event AccountUpdated to LedgerAccountChanged
  rename field AccountUpdated.balance to updated_balance
  rename command CreditAccount to AdjustAccount
  rename field CreditAccount.delta to adjustment
  rename outcome CreditAccount.Credited to Adjusted
  rename field CreditAccount.Credited.balance to updated_balance
}
"#;

pub(crate) const V4_CONTRACT: &str = r#"
contract CoexistenceSuite version 4 {
  enum AccountState {
    Active,
    Frozen,
  }

  entity LedgerAccount {
    key (org_id: uuid, account_id: uuid)
    field balance: i64
    field account_name: string<64>
    field state: AccountState
    field tier_code: i64
    index by_org_label (org_id, account_name, account_id) cover (balance)
    unique by_org_label_unique (org_id, account_name)
    invariant bounded_tier_code: tier_code <= 10000
  }

  aggregate Accounts {
    root LedgerAccount
    partition_by org_id
    conflict_key (org_id, account_id)
    invariant non_negative_balance: balance >= 0
  }

  event LedgerAccountChanged {
    partition_by (org_id)
    org_id: uuid
    account_id: uuid
    updated_balance: i64
    v2_tag: optional<string<64>>
  }

  command OpenAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input balance: i64
    input account_name: string<64>
    input state: AccountState
    idempotency_key req_key
    create LedgerAccount(org_id, account_id) as account
      else AlreadyOpen {}
    set account.balance = balance
    set account.account_name = account_name
    set account.state = state
    set account.tier_code = balance + 10
    emit LedgerAccountChanged {
      org_id: org_id,
      account_id: account_id,
      updated_balance: account.balance,
      v2_tag: null,
    }
    return Opened { balance: account.balance }
  }

  command AdjustAccount {
    input req_key: string<128>
    input org_id: uuid
    input account_id: uuid
    input adjustment: i64
    idempotency_key req_key
    mutate LedgerAccount(org_id, account_id) as account
      else AccountMissing {}
    set account.balance = account.balance + adjustment
    set account.tier_code = account.tier_code + adjustment
    emit LedgerAccountChanged {
      org_id: org_id,
      account_id: account_id,
      updated_balance: account.balance,
      v2_tag: null,
    }
    return Adjusted { updated_balance: account.balance }
  }

  role OrderOrchestrator {
    commands (
      AdjustAccount
    )
  }

  saga CrossOrgCredit {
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
      command AdjustAccount(req_a, org_a, account_a, delta_a)
      compensate AdjustAccount(req_a, org_a, account_a, delta_a)
      on Adjusted (effectful) => next credit_b
      on AccountMissing (no_effect) => abort MissingAccountA {}
    }

    step credit_b {
      command AdjustAccount(req_b, org_b, account_b, delta_b)
      on Adjusted (effectful) => complete CompletedBoth { balance_b: credit_b.updated_balance }
      on AccountMissing (no_effect) => compensate MissingAccountB {}
    }
  }
}
"#;

pub(crate) const V3_TO_V4_MIGRATION: &str = r#"
migration CoexistenceSuite from 3 to 4 {
  retire field LedgerAccount.v2_memo
  retire field OpenAccount.v2_memo
}
"#;

pub(crate) const QUERY_GET_V1: &str = r#"
query GetAccount(
    $org_id: Account.org_id,
    $account_id: Account.account_id,
) {
    one account from Account
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            balance
            label
            state
        }
    }

    outcomes Found | NotFound
}
"#;

pub(crate) const QUERY_LIST_V1: &str = r#"
query ListAccounts(
    $org_id: Account.org_id,
) {
    many accounts from Account
        where org_id == $org_id
        order by label asc, account_id asc
        take 25

    return Found {
        accounts: accounts {
            account_id
            balance
            label
        }
    }

    outcomes Found
}
"#;

pub(crate) const REACTIVE_V1: &str = r#"
reactive AccountActivity version 1 {
  stream AccountEvents($org_id: Account.org_id) {
    partition (org_id = $org_id);
    event AccountUpdated select (
      org_id,
      account_id,
      balance
    );
  }

  watch WatchAccounts(
    $org_id: Account.org_id
  ) query ListAccounts updates reset;
}
"#;

pub(crate) const QUERY_GET_V2: &str = r#"
query GetAccount(
    $org_id: Account.org_id,
    $account_id: Account.account_id,
) {
    one account from Account
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            balance
            label
            state
            tier_code
            v2_memo
        }
    }

    outcomes Found | NotFound
}
"#;

pub(crate) const REACTIVE_V2: &str = r#"
reactive AccountActivity version 1 {
  stream AccountEvents($org_id: Account.org_id) {
    partition (org_id = $org_id);
    event AccountUpdated select (
      org_id,
      account_id,
      balance
    );
  }

  watch WatchAccounts(
    $org_id: Account.org_id
  ) query ListAccounts updates reset;
}
"#;

pub(crate) const QUERY_GET_V3: &str = r#"
query GetAccount(
    $org_id: LedgerAccount.org_id,
    $account_id: LedgerAccount.account_id,
) {
    one account from LedgerAccount
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            balance
            account_name
            state
            tier_code
            v2_memo
        }
    }

    outcomes Found | NotFound
}
"#;

pub(crate) const QUERY_LIST_V3: &str = r#"
query ListAccounts(
    $org_id: LedgerAccount.org_id,
) {
    many accounts from LedgerAccount
        where org_id == $org_id
        order by account_name asc, account_id asc
        take 25

    return Found {
        accounts: accounts {
            account_id
            balance
            account_name
        }
    }

    outcomes Found
}
"#;

pub(crate) const REACTIVE_V3: &str = r#"
reactive AccountActivity version 1 {
  stream AccountEvents($org_id: LedgerAccount.org_id) {
    partition (org_id = $org_id);
    event LedgerAccountChanged select (
      org_id,
      account_id,
      updated_balance
    );
  }

  watch WatchAccounts(
    $org_id: LedgerAccount.org_id
  ) query ListAccounts updates reset;
}
"#;

pub(crate) const QUERY_GET_V4: &str = r#"
query GetAccount(
    $org_id: LedgerAccount.org_id,
    $account_id: LedgerAccount.account_id,
) {
    one account from LedgerAccount
        where org_id == $org_id && account_id == $account_id
        else NotFound

    return Found {
        account: account {
            account_id
            balance
            account_name
            state
            tier_code
        }
    }

    outcomes Found | NotFound
}
"#;

pub(crate) const REACTIVE_V4: &str = r#"
reactive AccountActivity version 1 {
  stream AccountEvents($org_id: LedgerAccount.org_id) {
    partition (org_id = $org_id);
    event LedgerAccountChanged select (
      org_id,
      account_id,
      updated_balance
    );
  }

  watch WatchAccounts(
    $org_id: LedgerAccount.org_id
  ) query ListAccounts updates reset;
}
"#;

pub(crate) struct VersionArtifacts {
    pub(crate) version: u64,
    pub(crate) credential_path: PathBuf,
    pub(crate) contract_bundle_hash: [u8; 32],
    pub(crate) query_module_hash: [u8; 32],
    pub(crate) reactive_module_hash: [u8; 32],
    pub(crate) lock_hash_hex: String,
}

impl VersionArtifacts {
    pub(crate) fn build_query(
        &self,
        query_name: &str,
        params: BTreeMap<String, ApplicationValue>,
        read_after_commit: Option<u64>,
    ) -> TestResult<NamedQuery> {
        let contract = ApplicationContract::Exact {
            lineage: LINEAGE.to_owned(),
            version: self.version,
            bundle_hash: Some(self.contract_bundle_hash),
        };
        let mut options = QueryOptions::default();
        if let Some(seq) = read_after_commit {
            options = options.read_after_commit(seq);
        }
        Ok(NamedQuery::new(
            contract,
            query_name,
            Some(self.query_module_hash),
            params,
            None,
        )?
        .with_options(options)?)
    }

    pub(crate) fn build_watch_operation(
        &self,
        org_idx: u32,
    ) -> TestResult<ApplicationReactiveOperation> {
        Ok(ApplicationReactiveOperation::new(
            self.reactive_module_hash,
            "WatchAccounts",
            BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        )?)
    }

    pub(crate) fn build_consumer(
        &self,
        org_idx: u32,
        consumer_name: &str,
    ) -> TestResult<ApplicationEventConsumer> {
        let op = ApplicationReactiveOperation::new(
            self.reactive_module_hash,
            "AccountEvents",
            BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        )?;
        Ok(ApplicationEventConsumer::new(op, consumer_name)?)
    }
}

pub(crate) fn bootstrap_migration_operator(ws: &TestWorkspace) -> TestResult<()> {
    let bootstrap_req_path = ws.root().join("bootstrap-coex.json");
    let mut audiences = vec![GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
    audiences.sort_unstable();
    let request = serde_json::json!({
        "principal_id": "coex-operator",
        "actor_kind": "human",
        "requested_lifetime_seconds": 86400,
        "audiences": audiences,
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "validate_contract"},
                {"type": "read_contract"},
                {"type": "deploy_contract"},
                {"type": "read_health"},
                {"type": "create_capability"},
                {"type": "revoke_capability"},
                {"type": "administer_capabilities"},
                {"type": "migrate_contract", "contract_lineage": LINEAGE},
                {"type": "install_application", "contract_lineage": LINEAGE}
            ],
            "field_visibility": [],
            "max_scan_rows": 5000,
            "approval_required": []
        }
    });
    fs::write(&bootstrap_req_path, serde_json::to_vec(&request)?)?;
    fs::set_permissions(&bootstrap_req_path, fs::Permissions::from_mode(0o600))?;

    let bootstrap_client_toml = ws.root().join("bootstrap-coex-client.toml");
    ws.write_client_config(&bootstrap_client_toml, None)?;
    let bootstrap_material = ws.root().join("bootstrap-coex.material");

    require_cli_success(
        run_cli(
            [
                "--config".into(),
                bootstrap_client_toml.into_os_string(),
                "capability".into(),
                "bootstrap".into(),
                "--request".into(),
                bootstrap_req_path.into_os_string(),
                "--generate".into(),
                bootstrap_material.into_os_string(),
                "--bearer-output".into(),
                ws.operator_credential_path.clone().into_os_string(),
            ],
            None,
        )?,
        "operator bootstrap with migrate_contract",
    )?;

    ws.write_client_config(&ws.operator_config_path, Some(&ws.operator_credential_path))?;

    // Also write `riffdb.toml` inside `ws.app_dir` for project-scoped `riffdb migrate` / `riffdb push`.
    let project_toml = format!(
        concat!(
            "[client]\n",
            "endpoint = \"https://127.0.0.1:{}\"\n",
            "database = \"default\"\n",
            "output = \"json\"\n",
            "max_attempts = 3\n",
            "credential_file = {:?}\n",
            "tls_trust_root = {:?}\n",
            "tls_server_name = \"127.0.0.1\"\n\n",
            "[project]\n",
            "schema = \"riffdb.application.json\"\n",
            "generators = []\n"
        ),
        ws.grpc_port, ws.operator_credential_path, ws.ca_cert_path,
    );
    let project_toml_path = ws.app_dir.join("riffdb.toml");
    fs::write(&project_toml_path, project_toml)?;
    fs::set_permissions(&project_toml_path, fs::Permissions::from_mode(0o600))?;
    Ok(())
}

pub(crate) fn create_org_scoped_saga_credential(
    ws: &TestWorkspace,
    aggregate_type_id: AggregateTypeId,
    org_uuid_bytes: [u8; 16],
    credit_command_stable_id: u32,
    principal_id: &str,
    file_stem: &str,
    capability_id: Option<&str>,
) -> TestResult<PathBuf> {
    let mut pk_builder = PartitionKeyBuilder::new(aggregate_type_id);
    pk_builder
        .push_uuid(&org_uuid_bytes)
        .map_err(|err| format!("partition key push_uuid failed: {err:?}"))?;
    let partition_key = pk_builder
        .finish()
        .map_err(|err| format!("partition key build failed: {err:?}"))?;
    let partition_b64 = base64::engine::general_purpose::STANDARD.encode(partition_key.as_bytes());

    let req_path = ws.root().join(format!("{file_stem}-cap.json"));
    let cred_path = ws.root().join(format!("{file_stem}.credential"));
    let mut audiences = vec![GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
    audiences.sort_unstable();
    let req_json = serde_json::json!({
        "principal_id": principal_id,
        "actor_kind": "agent",
        "requested_lifetime_seconds": 3600,
        "audiences": audiences,
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {
                "type": "explicit",
                "partitions": [
                    {
                        "contract_lineage": LINEAGE,
                        "partition_key": partition_b64
                    }
                ]
            },
            "permissions": [
                {
                    "type": "invoke_command",
                    "contract_lineage": LINEAGE,
                    "stable_id": credit_command_stable_id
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
    fs::write(&req_path, serde_json::to_vec(&req_json)?)?;
    fs::set_permissions(&req_path, fs::Permissions::from_mode(0o600))?;

    let mut arguments = vec![
        "--config".into(),
        ws.operator_config_path.clone().into_os_string(),
        "capability".into(),
        "create".into(),
        "--request".into(),
        req_path.into_os_string(),
    ];
    if let Some(capability_id) = capability_id {
        arguments.push("--capability-id".into());
        arguments.push(capability_id.into());
    }
    arguments.push("--credential-output".into());
    arguments.push(cred_path.clone().into_os_string());
    require_cli_success(
        run_cli(arguments, None)?,
        "capability create org-a-scoped saga credential",
    )?;
    Ok(cred_path)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn stage_application_files(
    ws: &TestWorkspace,
    version: u64,
    contract_src: &str,
    get_query_src: &str,
    list_query_src: &str,
    reactive_src: &str,
    commands: &[&str],
    migration: Option<(&str, &str)>,
) -> TestResult<()> {
    fs::create_dir_all(ws.app_dir.join("riffdb/queries"))?;
    fs::create_dir_all(ws.app_dir.join("riffdb/reactive"))?;
    fs::create_dir_all(ws.app_dir.join("riffdb/migrations"))?;
    fs::create_dir_all(ws.app_dir.join("riffdb/parents"))?;

    let operator_toml = fs::read_to_string(&ws.operator_config_path)?;
    let project_toml = format!(
        "{operator_toml}\n[project]\nschema = \"riffdb.application.json\"\ngenerators = [\"go\", \"mcp\", \"python\", \"rust\", \"typescript\"]\n"
    );
    let project_toml_path = ws.app_dir.join("riffdb.toml");
    fs::write(&project_toml_path, project_toml)?;
    fs::set_permissions(&project_toml_path, fs::Permissions::from_mode(0o600))?;

    let migrations_json = if let Some((mig_name, mig_src)) = migration {
        let prev_version = version - 1;
        let prev_bundle_rel = format!("riffdb/parents/v{prev_version}.contract.bundle");
        fs::copy(
            ws.app_dir.join("generated/riffdb.contract.bundle"),
            ws.app_dir.join(&prev_bundle_rel),
        )?;
        let mig_rel = format!("riffdb/migrations/{mig_name}.riffm");
        fs::write(ws.app_dir.join(&mig_rel), mig_src)?;
        let prev_bytes = fs::read(ws.app_dir.join(&prev_bundle_rel))?;
        let prev_bundle = riffdb_contract_ir::ContractBundle::decode(&prev_bytes)?;
        let (cand_bundle, _mig_bundle) =
            riffdb_contract_compiler::compile_contract_migration_successor(
                contract_src,
                mig_src,
                &prev_bundle,
            )
            .map_err(|err| {
                format!("compile_contract_migration_successor(v{version}) failed: {err}")
            })?;
        let qm_cand = riffdb_query_module::QueryModuleCandidate::new(
            riffdb_query_module::QueryModuleName::new("coexistence_queries")
                .map_err(|e| format!("qm name: {e:?}"))?,
            riffdb_query_module::QueryModuleVersion::new(version).ok_or("qm ver")?,
            vec![
                riffdb_query_module::NamedQuerySource::new("GetAccount", get_query_src.to_owned())
                    .map_err(|e| format!("nq1: {e:?}"))?,
                riffdb_query_module::NamedQuerySource::new(
                    "ListAccounts",
                    list_query_src.to_owned(),
                )
                .map_err(|e| format!("nq2: {e:?}"))?,
            ],
        )
        .map_err(|e| format!("qm cand: {e:?}"))?;
        let qm = riffdb_query_module::QueryModule::compile(qm_cand, &cand_bundle)
            .map_err(|e| format!("QueryModule::compile(v{version}) failed: {e:?}"))?;
        let rm = riffdb_query_module::compile_reactive_source(
            reactive_src,
            &cand_bundle,
            std::slice::from_ref(&qm),
        )
        .map_err(|e| format!("compile_reactive_source(v{version}) failed: {e:?}"))?;
        let _ = rm;
        vec![serde_json::json!({
            "source": mig_rel,
            "parent_bundle": prev_bundle_rel,
        })]
    } else {
        Vec::new()
    };

    fs::write(ws.app_dir.join("riffdb/contract.riff"), contract_src)?;
    fs::write(
        ws.app_dir.join("riffdb/queries/get_account.riffq"),
        get_query_src,
    )?;
    fs::write(
        ws.app_dir.join("riffdb/queries/list_accounts.riffq"),
        list_query_src,
    )?;
    fs::write(
        ws.app_dir.join("riffdb/reactive/account_activity.riffr"),
        reactive_src,
    )?;

    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "coexistence-suite",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": LINEAGE,
            "version": version
        },
        "generation": {
            "go": "generated/go/client.go",
            "rust": "generated/rust/client.rs",
            "typescript": "generated/typescript/client.ts",
            "python": "generated/python/client.py",
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": migrations_json,
        "query_modules": [
            {
                "name": "coexistence_queries",
                "version": version,
                "queries": [
                    { "name": "GetAccount", "source": "riffdb/queries/get_account.riffq" },
                    { "name": "ListAccounts", "source": "riffdb/queries/list_accounts.riffq" }
                ]
            }
        ],
        "reactive_modules": [
            {
                "name": "AccountActivity",
                "version": 1,
                "source": "riffdb/reactive/account_activity.riffr"
            }
        ],
        "roles": [
            {
                "name": APP_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["GetAccount", "ListAccounts"],
                "commands": commands,
                "event_streams": ["AccountEvents"],
                "watch_queries": ["WatchAccounts"],
                "agent_subscriptions": [],
                "row_policies": []
            }
        ],
        "seed_inputs": []
    });
    fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;

    let lock_out = run_cli(
        [
            "--config".into(),
            ws.operator_config_path.clone().into_os_string(),
            "application".into(),
            "lock".into(),
            "riffdb.application.json".into(),
            "--write".into(),
        ],
        Some(&ws.app_dir),
    )?;
    if !lock_out.status.success() {
        let check_out = run_cli(
            [
                "application".into(),
                "check".into(),
                "riffdb.application.json".into(),
                "--source-only".into(),
            ],
            Some(&ws.app_dir),
        )?;
        return Err(format!(
            "application lock --write (v{version}) failed: stdout={} stderr={} | check --source-only: stdout={} stderr={}",
            String::from_utf8_lossy(&lock_out.stdout),
            String::from_utf8_lossy(&lock_out.stderr),
            String::from_utf8_lossy(&check_out.stdout),
            String::from_utf8_lossy(&check_out.stderr),
        )
        .into());
    }
    require_cli_success(
        run_cli(
            [
                "application".into(),
                "generate".into(),
                "riffdb.application.json".into(),
                "--locked".into(),
            ],
            Some(&ws.app_dir),
        )?,
        "application generate --locked",
    )?;
    Ok(())
}

pub(crate) fn read_locked_artifacts_and_bind_role(
    ws: &TestWorkspace,
    version: u64,
) -> TestResult<VersionArtifacts> {
    let credential_path = ws.root().join(format!("coex-role-v{version}.credential"));
    let mut sorted_audiences = [GRPC_AUDIENCE.to_owned(), ws.mcp_audience()];
    sorted_audiences.sort_unstable();
    require_cli_success(
        run_cli(
            [
                "--config".into(),
                ws.operator_config_path.clone().into_os_string(),
                "role".into(),
                "bind".into(),
                "riffdb.application.json".into(),
                "--role".into(),
                APP_ROLE.into(),
                "--principal".into(),
                "coex-app-service".into(),
                "--actor-kind".into(),
                "agent".into(),
                "--lifetime-seconds".into(),
                "3600".into(),
                "--audience".into(),
                sorted_audiences[0].clone().into(),
                "--audience".into(),
                sorted_audiences[1].clone().into(),
                "--credential-output".into(),
                credential_path.clone().into_os_string(),
            ],
            Some(&ws.app_dir),
        )?,
        "role bind coexistence role",
    )?;

    let lock_bytes = fs::read(ws.app_dir.join("riffdb.application.lock.json"))?;
    let lock_decoded = riffdb_query_module::ApplicationLock::decode_canonical(&lock_bytes)
        .map_err(|err| format!("decode canonical lock failed: {err:?}"))?;
    let lock_hash_hex = {
        let mut hex = String::with_capacity(64);
        for byte in lock_decoded.identity().as_bytes() {
            use std::fmt::Write as _;
            let _ = write!(hex, "{byte:02x}");
        }
        hex
    };
    let lock_json: Value = serde_json::from_slice(&lock_bytes)?;
    let contract_bundle_hash = decode_hex_32(
        lock_json["contract"]["bundle_hash"]
            .as_str()
            .ok_or("missing contract.bundle_hash")?,
    )?;
    let query_module_hash = decode_hex_32(
        lock_json["modules"][0]["module_hash"]
            .as_str()
            .ok_or("missing modules[0].module_hash")?,
    )?;
    let reactive_module_hash = decode_hex_32(
        lock_json["reactive_modules"][0]["module_hash"]
            .as_str()
            .ok_or("missing reactive_modules[0].module_hash")?,
    )?;

    Ok(VersionArtifacts {
        version,
        credential_path,
        contract_bundle_hash,
        query_module_hash,
        reactive_module_hash,
        lock_hash_hex,
    })
}

pub(crate) fn parse_cli_json(stdout: &[u8], context: &str) -> TestResult<Value> {
    let text = std::str::from_utf8(stdout)?;
    for line in text.lines().rev() {
        let trimmed = line.trim();
        if trimmed.starts_with('{') {
            return Ok(serde_json::from_str(trimmed)?);
        }
    }
    Err(format!("{context}: no JSON line in CLI stdout: {text}").into())
}

pub(crate) fn assert_contract_mismatch(
    err: &ApplicationClientError,
    context: &str,
) -> TestResult<()> {
    if let Some(sem) = err.semantic_error()
        && sem.code() == ApplicationErrorCode::ContractMismatch
    {
        return Ok(());
    }
    match err {
        ApplicationClientError::Client(client_err) => {
            if let Some(public_err) = client_err.public_error()
                && public_err.kind() == PublicErrorKind::ContractMismatch
            {
                return Ok(());
            }
            Err(format!(
                "{context}: expected RDB-CONTRACT-0101 ContractMismatch, got client error: {client_err}"
            )
            .into())
        }
        other => Err(format!(
            "{context}: expected RDB-CONTRACT-0101 ContractMismatch, got: {other:?}"
        )
        .into()),
    }
}

pub(crate) fn uuid_bytes_for(index: u32) -> [u8; 16] {
    *riffdb_client_rust::ApplicationUuid::from_text(uuid_str(index))
        .expect("valid uuid")
        .as_bytes()
}

pub(crate) fn outcome_field<'a>(
    res: &'a ApplicationCommandResult,
    field: &str,
) -> Option<&'a ApplicationValue> {
    match res.outcome_value.as_ref()? {
        ApplicationValue::Record(fields) => fields.get(field),
        _ => None,
    }
}

pub(crate) fn proto_value(value: ApplicationValue) -> v1::Value {
    let kind = match value {
        ApplicationValue::Null => v1::value::Kind::NullValue(0),
        ApplicationValue::Bool(v) => v1::value::Kind::BoolValue(v),
        ApplicationValue::I64(v) => v1::value::Kind::I64Value(v),
        ApplicationValue::U64(v) => v1::value::Kind::U64Value(v),
        ApplicationValue::String(v) => v1::value::Kind::StringValue(v),
        ApplicationValue::Enum(v) => v1::value::Kind::EnumValue(v1::EnumValue {
            type_id: 0,
            variant_id: 0,
            name: v,
        }),
        ApplicationValue::Uuid(u) => v1::value::Kind::UuidValue(u.as_bytes().to_vec()),
        ApplicationValue::Bytes(b) => v1::value::Kind::BytesValue(b),
        ApplicationValue::Record(fields) => v1::value::Kind::RecordValue(v1::ValueRecord {
            fields: fields
                .into_iter()
                .map(|(name, v)| v1::ValueField {
                    field_id: None,
                    name,
                    value: Some(proto_value(v)),
                })
                .collect(),
        }),
        other => panic!("unsupported proto_value helper variant: {other:?}"),
    };
    v1::Value { kind: Some(kind) }
}

pub(crate) async fn wait_for_migration_succeeded(
    ws: &TestWorkspace,
    operation_id: &str,
) -> TestResult<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let out = run_cli(
            [
                "--output".into(),
                "json".into(),
                "migrate".into(),
                "operation".into(),
                operation_id.into(),
            ],
            Some(&ws.app_dir),
        )?;
        if !out.status.success() {
            if Instant::now() >= deadline {
                return Err(format!(
                    "migration {operation_id} poll failed at deadline: stdout={} stderr={}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }
        let json = parse_cli_json(&out.stdout, "migrate operation")?;
        let phase = json["result"]["phase"]
            .as_str()
            .or_else(|| json["phase"].as_str())
            .unwrap_or("");
        if phase == "succeeded" {
            return Ok(());
        }
        if phase == "failed_closed" {
            return Err(format!("migration {operation_id} failed closed: {json}").into());
        }
        if Instant::now() >= deadline {
            return Err(format!("migration {operation_id} timed out; last={json}").into());
        }
        tokio::task::yield_now().await;
    }
}

pub(crate) struct MultiDbServer {
    pub(crate) controller: Option<ChildProcessController>,
}

impl MultiDbServer {
    pub(crate) fn shutdown(&mut self) -> TestResult<()> {
        if let Some(mut controller) = self.controller.take() {
            let outcome = controller.shutdown_cleanly(b"shutdown\n", Duration::from_secs(30))?;
            if !outcome.status.success() {
                return Err(
                    format!("riffdbd exited non-zero on shutdown: {}", outcome.status).into(),
                );
            }
        }
        Ok(())
    }

    /// Waits for the daemon to end at a process cut the saga barrier armed.
    #[cfg(riffdb_catalog_v3_leg)]
    pub(crate) fn wait_for_barrier_crash(&mut self) -> TestResult<()> {
        let mut controller = self.controller.take().ok_or("riffdbd is not running")?;
        let exit = controller.wait_for_exit(Duration::from_secs(30))?;
        if exit.status.code() != Some(saga_step_barrier::CRASH_EXIT_CODE) {
            return Err(format!("riffdbd did not end at the barrier cut: {}", exit.status).into());
        }
        Ok(())
    }
}

impl Drop for MultiDbServer {
    fn drop(&mut self) {
        if let Some(mut controller) = self.controller.take() {
            let _ = controller.shutdown_cleanly(b"shutdown\n", Duration::from_secs(5));
        }
    }
}

pub(crate) fn saga_step_barrier_dir(ws: &TestWorkspace) -> PathBuf {
    ws.root().join("saga-step-barrier")
}

pub(crate) fn spawn_coexistence_server(
    ws: &TestWorkspace,
    options: &ServerOptions,
) -> TestResult<MultiDbServer> {
    let sibling_db = ws.root().join("sibling.redb");
    let sibling_backup = ws.root().join("sibling-backups");
    let server_logs = ws.root().join("server-logs");
    fs::create_dir_all(&sibling_backup)?;
    fs::set_permissions(&sibling_backup, fs::Permissions::from_mode(0o700))?;
    fs::create_dir_all(&server_logs)?;
    fs::set_permissions(&server_logs, fs::Permissions::from_mode(0o700))?;
    let config = format!(
        concat!(
            "[server]\n",
            "audience = {:?}\n",
            "redb_commit_profile = {:?}\n",
            "mcp_listen = \"127.0.0.1:{}\"\n",
            "mcp_origins = [{:?}]\n",
            "capability_keys = {:?}\n",
            "idempotency_keys = {:?}\n\n",
            "[server.logging]\n",
            "level = \"debug\"\n",
            "stderr = false\n",
            "directory = {:?}\n",
            "max_file_bytes = 4194304\n",
            "max_files = 2\n\n",
            "[server.application_listener]\n",
            "mode = \"direct_tls\"\n",
            "listen = \"127.0.0.1:{}\"\n",
            "public_endpoint = \"https://127.0.0.1:{}\"\n",
            "certificate_chain = {:?}\n",
            "private_key = {:?}\n\n",
            "[server.application_listener.bounds]\n",
            "max_connections = 64\n",
            "max_streams_per_connection = 128\n",
            "handshake_timeout_seconds = 5\n",
            "drain_timeout_seconds = 5\n\n",
            "[databases.default]\n",
            "path = {:?}\n",
            "backup_root = {:?}\n",
            "environment = {:?}\n\n",
            "[databases.sibling]\n",
            "path = {:?}\n",
            "backup_root = {:?}\n",
            "environment = {:?}\n"
        ),
        GRPC_AUDIENCE,
        options.commit_profile.as_toml_str(),
        ws.mcp_port,
        ALLOWED_MCP_ORIGIN,
        ws.capability_keys_path,
        ws.idempotency_keys_path,
        server_logs,
        ws.grpc_port,
        ws.grpc_port,
        ws.server_cert_path,
        ws.server_key_path,
        ws.database_path,
        ws.backup_root,
        options.environment,
        sibling_db,
        sibling_backup,
        options.environment,
    );
    fs::write(&ws.server_config_path, config)?;
    fs::set_permissions(&ws.server_config_path, fs::Permissions::from_mode(0o600))?;
    let spec = ChildProcessSpec::new(std::env::current_exe()?)?
        .clear_environment()
        .arg("--config")?
        .arg(ws.server_config_path.as_os_str().to_owned())?
        .env(SERVER_CHILD_ENV, "1")?
        .env(
            saga_step_barrier::SAGA_STEP_BARRIER_DIR_ENV,
            saga_step_barrier_dir(ws).into_os_string(),
        )?;
    let controller = ChildProcessController::spawn(&spec)?;
    let ready_prefix = "riffdbd-ready-v1\t";
    let ready = controller.wait_for_readiness(ready_prefix, Duration::from_secs(30))?;
    if ready != format!("{ready_prefix}127.0.0.1:{}", ws.grpc_port) {
        return Err(format!("unexpected riffdbd readiness line: {ready}").into());
    }
    Ok(MultiDbServer {
        controller: Some(controller),
    })
}
