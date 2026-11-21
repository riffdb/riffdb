// req: EVL-007, EVL-009, MIG-015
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
//! The same binary also proves the saga resume and cancel authority rules
//! against their own database (`saga_authority_boundary`).

#[allow(dead_code)]
#[path = "../public_guarantees/support.rs"]
mod support;

#[path = "support/saga_step_barrier.rs"]
mod saga_step_barrier;

mod saga_authority_boundary;
mod saga_namespace_boundary;

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use base64::Engine as _;
use riffdb_client_rust::{
    ApplicationClientError, ApplicationCommand, ApplicationCommandResult, ApplicationContract,
    ApplicationEventConsumer, ApplicationLiveQueryUpdate, ApplicationReactiveOperation,
    ApplicationRecord, ApplicationValue, AttemptBudget, ClientSagaDisposition, ClientSagaStatus,
    CommandOutcomeRecovery, EventConsumerOptions, IdempotentCommand, NamedQuery, QueryOptions,
    RiffDbClient, v1,
};
use riffdb_errors::{ApplicationErrorCode, PublicErrorKind};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use riffdb_types::{AggregateTypeId, PartitionKeyBuilder};
use serde_json::Value;
use tokio::time::timeout;

use saga_step_barrier::SagaStepBarrier;
use support::{
    ALLOWED_MCP_ORIGIN, CommitProfile, GRPC_AUDIENCE, SERVER_CHILD_ENV, ServerOptions, TestResult,
    TestWorkspace, app_uuid, decode_hex_32, execute_grpc_command, execute_grpc_query,
    require_cli_success, run_cli, uuid_str,
};

const LINEAGE: &str = "CoexistenceSuite";
const APP_ROLE: &str = "CoexistenceRole";
const LIVE_STREAM_TIMEOUT: Duration = Duration::from_secs(15);

const V1_CONTRACT: &str = r#"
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

const V2_CONTRACT: &str = r#"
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

const V1_TO_V2_MIGRATION: &str = r#"
migration CoexistenceSuite from 1 to 2 {
  transform Account {
    set tier_code = old.balance + 10
  }
}
"#;

const V3_CONTRACT: &str = r#"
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

const V2_TO_V3_MIGRATION: &str = r#"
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

const V4_CONTRACT: &str = r#"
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

const V3_TO_V4_MIGRATION: &str = r#"
migration CoexistenceSuite from 3 to 4 {
  retire field LedgerAccount.v2_memo
  retire field OpenAccount.v2_memo
}
"#;

const QUERY_GET_V1: &str = r#"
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

const QUERY_LIST_V1: &str = r#"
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

const REACTIVE_V1: &str = r#"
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

const QUERY_GET_V2: &str = r#"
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

const REACTIVE_V2: &str = r#"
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

const QUERY_GET_V3: &str = r#"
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

const QUERY_LIST_V3: &str = r#"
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

const REACTIVE_V3: &str = r#"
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

const QUERY_GET_V4: &str = r#"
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

const REACTIVE_V4: &str = r#"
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

struct VersionArtifacts {
    version: u64,
    credential_path: PathBuf,
    contract_bundle_hash: [u8; 32],
    query_module_hash: [u8; 32],
    reactive_module_hash: [u8; 32],
    lock_hash_hex: String,
}

impl VersionArtifacts {
    fn build_query(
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

    fn build_watch_operation(&self, org_idx: u32) -> TestResult<ApplicationReactiveOperation> {
        Ok(ApplicationReactiveOperation::new(
            self.reactive_module_hash,
            "WatchAccounts",
            BTreeMap::from([("org_id".to_owned(), app_uuid(org_idx))]),
        )?)
    }

    fn build_consumer(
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

fn bootstrap_migration_operator(ws: &TestWorkspace) -> TestResult<()> {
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

fn create_org_scoped_saga_credential(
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
fn stage_application_files(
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

fn read_locked_artifacts_and_bind_role(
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

fn parse_cli_json(stdout: &[u8], context: &str) -> TestResult<Value> {
    let text = std::str::from_utf8(stdout)?;
    for line in text.lines().rev() {
        let trimmed = line.trim();
        if trimmed.starts_with('{') {
            return Ok(serde_json::from_str(trimmed)?);
        }
    }
    Err(format!("{context}: no JSON line in CLI stdout: {text}").into())
}

/// Every command of the suite contract declares `idempotency_key req_key`.
fn recover_by_req_key() -> CommandOutcomeRecovery {
    CommandOutcomeRecovery::IdempotencyInput {
        contract_lineage: LINEAGE.to_owned(),
        input: "req_key".to_owned(),
    }
}

fn assert_contract_mismatch(err: &ApplicationClientError, context: &str) -> TestResult<()> {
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

fn uuid_bytes_for(index: u32) -> [u8; 16] {
    *riffdb_client_rust::ApplicationUuid::from_text(uuid_str(index))
        .expect("valid uuid")
        .as_bytes()
}

fn outcome_field<'a>(
    res: &'a ApplicationCommandResult,
    field: &str,
) -> Option<&'a ApplicationValue> {
    match res.outcome_value.as_ref()? {
        ApplicationValue::Record(fields) => fields.get(field),
        _ => None,
    }
}

fn proto_value(value: ApplicationValue) -> v1::Value {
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

async fn wait_for_migration_succeeded(ws: &TestWorkspace, operation_id: &str) -> TestResult<()> {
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

struct MultiDbServer {
    controller: Option<ChildProcessController>,
}

impl MultiDbServer {
    fn shutdown(&mut self) -> TestResult<()> {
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
}

impl Drop for MultiDbServer {
    fn drop(&mut self) {
        if let Some(mut controller) = self.controller.take() {
            let _ = controller.shutdown_cleanly(b"shutdown\n", Duration::from_secs(5));
        }
    }
}

fn saga_step_barrier_dir(ws: &TestWorkspace) -> PathBuf {
    ws.root().join("saga-step-barrier")
}

fn spawn_coexistence_server(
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

/// `ADR-0378` obligation `blocked-saga-terminates`.
///
/// `scope_blocked` sagas are parked on a step their live, org_a-scoped
/// capability can never be authorized for, with step 1 committed; each owner
/// cancels its own. `revoked` is parked the same way because its capability
/// was revoked; a no-wider capability of the same owner cancels it and
/// becomes the authority its compensation runs under. One cancel each drops
/// the blocked step. The sagas then terminate without ever running the
/// dropped step, and `retire-before` stops refusing.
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

    // The saga's own capability is revoked. A capability of the same owner
    // that is no wider cancels it; cancel rebinds the saga to that capability,
    // so the compensation it owes runs and one cancel terminates it.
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
    // Saga resume and cancel authority rules run against their own database too.
    saga_namespace_boundary::saga_namespace_principal_is_refused_at_capability_creation_and_authentication()
        .await?;
    eprintln!("[multi_version_coexistence] saga principal namespace scenarios passed");
    let saga_authority = TestWorkspace::new("coex-saga-authority")?;
    saga_authority_boundary::run_saga_authority_boundary(&saga_authority).await?;
    eprintln!("[multi_version_coexistence] saga authority boundary scenarios passed");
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
            recover_by_req_key(),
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
            recover_by_req_key(),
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
        let revoked_renewed_cred = create_org_scoped_saga_credential(
            ws,
            aggregate_type_id,
            uuid_bytes_for(org_a),
            credit_stable_id,
            "saga-revoked-owner",
            "org-a-saga-revoked-renewed",
            None,
        )?;
        let (_saga_revoked_renewed_app, meta_revoked_renewed) =
            ws.connect_app_client(&revoked_renewed_cred).await?;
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
        require_cli_success(
            run_cli(
                [
                    "--config".into(),
                    ws.operator_config_path.clone().into_os_string(),
                    "capability".into(),
                    "revoke".into(),
                    revoked_capability_id.into(),
                    "--reason".into(),
                    "requested".into(),
                ],
                None,
            )?,
            "revoke the v1 saga owner's capability",
        )?;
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
    // under v1, and the executor is held immediately before step 2 (`org_b`)
    // executes, so its persisted v1 invocation is still pending across cutover.
    let in_flight_saga_id = uuid_str(501);
    if !with_blocked_sagas {
        saga_barrier.hold_forward_step(&in_flight_saga_id, 1);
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
            .wait_forward_step_held(&in_flight_saga_id, 1)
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
        V2_CONTRACT,
        QUERY_GET_V2,
        QUERY_LIST_V1,
        REACTIVE_V2,
        &["OpenAccount", "CreditAccount", "CrossOrgCredit"],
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
        saga_barrier.release_forward_step(&in_flight_saga_id, 1);
        let terminal_saga = raw_client
            .await_saga(
                &in_flight_saga_id,
                Duration::from_secs(10),
                AttemptBudget::new(3).expect("nonzero budget"),
                &meta_v1,
            )
            .await?
            .ok_or("awaited in-flight v1 saga not found")?;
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
            recover_by_req_key(),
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
            recover_by_req_key(),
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
            recover_by_req_key(),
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
            recover_by_req_key(),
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
            recover_by_req_key(),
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
        "__saga_start__CrossOrgCredit".to_owned(),
        Some(1),
        BTreeMap::from([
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
        CommandOutcomeRecovery::NoStoredOutcome,
    )?;
    let new_v1_saga_res = execute_grpc_command(&mut grpc_v1, &meta_v1, new_v1_saga_cmd, 3).await?;
    assert_eq!(
        outcome_field(&new_v1_saga_res, "status"),
        Some(&ApplicationValue::String("completed".to_owned()))
    );

    // Verify org_b/acc_2 reflects BOTH v1 sagas, the one in flight across the cutover and the
    // one started under v2 (200 + 35 + 15 = 250), and preserves existing v2 `tier_code = 210`
    // (ADR-0372 F-151)!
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
        Some(&ApplicationValue::I64(250))
    );
    assert_eq!(
        b2_rec.fields.get("tier_code"),
        Some(&ApplicationValue::I64(210))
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
        V3_CONTRACT,
        QUERY_GET_V3,
        QUERY_LIST_V3,
        REACTIVE_V3,
        &["OpenAccount", "AdjustAccount", "CrossOrgCredit"],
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
    let xver_v2_first = execute_grpc_command(
        &mut grpc_v2,
        &meta_v2,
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
            recover_by_req_key(),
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
            recover_by_req_key(),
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
            recover_by_req_key(),
        )?,
        3,
    )
    .await?;
    assert_eq!(xver_v3_first.outcome.as_deref(), Some("Adjusted"));
    let expected_v3_bal = outcome_field(&xver_v3_first, "updated_balance")
        .cloned()
        .ok_or("missing Adjusted.updated_balance")?;

    let xver_v1_replay = execute_grpc_command(
        &mut grpc_v1,
        &meta_v1,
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
            recover_by_req_key(),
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
            recover_by_req_key(),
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
                recover_by_req_key(),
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
            recover_by_req_key(),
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
            &meta_v3,
        )
        .await?;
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
            recover_by_req_key(),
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
        V4_CONTRACT,
        QUERY_GET_V4,
        QUERY_LIST_V3,
        REACTIVE_V4,
        &["OpenAccount", "AdjustAccount", "CrossOrgCredit"],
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
                recover_by_req_key(),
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
                recover_by_req_key(),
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
            recover_by_req_key(),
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
