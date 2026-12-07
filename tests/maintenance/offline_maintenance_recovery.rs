#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-process WP-155 acceptance for public offline backup and restore.

use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{self, BufReader, Read, Write};
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::str;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use riffdb_auth::bootstrap_secret::{
    BootstrapCredential as RetainedBootstrapCredential, SystemEntropy,
    generate_bootstrap_credential, load_bootstrap_credential_file,
};
use riffdb_client_rust::generated::GeneratedCommand;
use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, AllocateBudgetOutcome, Amount, CONTRACT_LINEAGE, CONTRACT_VERSION,
    CreateBudget, CreateBudgetOutcome,
};
use riffdb_client_rust::{
    AttemptBudget, BackupNameV1, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, ClientError,
    CreateOfflineBackup, DetailsFreeStatus, OfflineMaintenanceOperationId,
    OfflineMaintenanceReplacementConfirmation, RestoreOfflineBackup, RetireOfflineBackup,
    RiffDbClient, generate_offline_maintenance_operation_id, generate_request_id, v1,
};
use riffdb_errors::PublicErrorKind;
use riffdb_storage_api::{DatabaseIdentityProbe, DatabaseIdentityProbePort};
use riffdb_storage_redb::RedbStore;
use riffdb_testkit_server::process::MAX_CHILD_COMPONENT_BYTES;
use riffdb_types::{EntityKeyBuilder, EntityTypeId};
use tokio::time::timeout;
use tonic::transport::Endpoint;

const AUDIENCE: &str = "riffdb-grpc-loopback";
const ENVIRONMENT: &str = "wp155-maintenance-test";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const SHUTDOWN_COMMAND: &[u8] = b"shutdown\n";
const SHUTDOWN_EVIDENCE_PREFIXES: [&str; 15] = [
    "riffdb-write-completion-groups-v1\t",
    "riffdb-dispatch-reasons-v1\t",
    "riffdb-shutdown-stages-v1\t",
    "riffdb-read-stages-v1\t",
    "riffdb-write-service-stages-v1\t",
    "riffdb-command-stages-v1\t",
    "riffdb-writer-evidence-v1\t",
    "riffdb-completion-lane-v1\t",
    "riffdb-writer-frame-census-v1\t",
    "riffdb-writer-flush-census-v1\t",
    "riffdb-writer-journal-stages-v1\t",
    "riffdb-writer-publication-stages-v2\t",
    "riffdb-writer-checkpoint-census-v1\t",
    "riffdb-writer-overlay-census-v1\t",
    "riffdb-query-execute-windows-v1\t",
];
const PROCESS_START_TIMEOUT: Duration = Duration::from_secs(30);
const MAINTENANCE_TIMEOUT: Duration = Duration::from_secs(90);
const PROCESS_STOP_TIMEOUT: Duration = Duration::from_secs(15);
const PROCESS_KILL_TIMEOUT: Duration = Duration::from_secs(5);
const PROCESS_REAPER_POLL: Duration = Duration::from_millis(10);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_LIFETIME_SECONDS: u32 = 3_600;
const FISCAL_YEAR: i64 = 2027;
const ORGANIZATION_ID: [u8; 16] = [0x31; 16];
const MATTER_ID: [u8; 16] = [0x42; 16];
const APPROVED_MINOR_UNITS: i128 = 10_000;
const ALLOCATED_MINOR_UNITS: i128 = 2_500;

const CAPABILITY_KEY_DOCUMENT: &[u8] = b"riffdb-capability-digest-keys-v1\n7:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEY_DOCUMENT: &[u8] = b"riffdb-idempotency-digest-keys-v1\n9:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
const BUDGET_CONTRACT: &str = include_str!("../../contracts/examples/budget.riff");
const FIXED_MCP_REGISTRY: &str =
    include_str!("../../crates/riffdb-api-mcp/fixtures/fixed-tool-registry-v1.json");

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_backup_restore_preserves_identity_and_rewinds_authoritative_history()
-> TestResult<()> {
    assert_no_mcp_maintenance_surface()?;

    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
    let backup_root = temporary.path().join("backups");
    let capability_keys_path = temporary.path().join("capability.keys");
    let idempotency_keys_path = temporary.path().join("idempotency.keys");
    let bootstrap_path = temporary.path().join("bootstrap.credential");

    write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
    let generated_bootstrap =
        generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    write_protected_file(
        &bootstrap_path,
        generated_bootstrap.render_document().expose_secret(),
    )?;
    drop(generated_bootstrap);
    let retained_bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
    let authenticated = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    let create_budget = CreateBudget {
        idempotency_key: "wp155-create-before-backup".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };
    let allocate_suffix = AllocateBudget {
        idempotency_key: "wp155-reused-after-rewind".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        matter_id: MATTER_ID,
        amount: amount(ALLOCATED_MINOR_UNITS)?,
    };
    let entity_key = budget_entity_key()?;

    let mut seed_process = ServerProcess::spawn(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let seed_address = seed_process.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    let mut seed_client = connect(seed_address).await?;

    let bootstrap = bounded_rpc(
        "bootstrap capability creation",
        seed_client.create_bootstrap_capability(
            bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await?;
    assert_bootstrap_created(bootstrap)?;

    let deployment = bounded_rpc(
        "budget contract deployment",
        seed_client.deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &authenticated,
        ),
    )
    .await?;
    assert_contract_activated(deployment)?;

    let created = bounded_rpc(
        "CreateBudget before backup",
        seed_client.execute_generated(&create_budget, one_attempt(), &authenticated),
    )
    .await?;
    if created.response().status != v1::execute_command_response::CompletionStatus::Committed as i32
        || created.response().commit_sequence != 1
    {
        return Err(test_failure(
            "the backup frontier was not seeded at authoritative commit 1",
        ));
    }
    let CreateBudgetOutcome::BudgetCreated { budget } = created.outcome() else {
        return Err(test_failure(
            "CreateBudget did not create the backup fixture",
        ));
    };
    if budget.allocated_amount.minor_units() != 0 {
        return Err(test_failure(
            "the pre-backup budget unexpectedly contained an allocation",
        ));
    }
    let entity_at_backup = found_entity(
        bounded_rpc(
            "entity read at backup frontier",
            seed_client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    if entity_at_backup.entity_version != 1 {
        return Err(test_failure(
            "the backup fixture entity was not at version 1",
        ));
    }
    drop(seed_client);
    seed_process.shutdown_cleanly()?;

    // This probe is deliberately test-only and runs with riffdbd fully stopped.
    // No maintenance request, SDK, gRPC adapter, CLI, or MCP path receives a
    // storage handle or filesystem path.
    let database_id_before_backup = probe_database_id_offline(&database_path)?;

    let mut process = ServerProcess::spawn(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let address = process.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    let mut client = connect(address).await?;

    let backup_name = BackupNameV1::new("rewind-point")?;
    let create_operation = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
    );
    let create_started = bounded_rpc(
        "public CreateOfflineBackup",
        client.create_offline_backup_with_retry(&create_operation, one_attempt(), &authenticated),
    )
    .await?;
    let create_accepted = require_started_operation(
        create_started.disposition,
        create_started.operation.as_ref(),
        v1::OfflineMaintenanceStartDisposition::Accepted,
        create_operation.operation_id(),
        v1::OfflineMaintenanceOperationKind::CreateBackup,
        &backup_name,
        v1::OfflineMaintenancePhase::Draining,
    )?;

    let create_terminal =
        poll_terminal_operation(&mut client, create_operation.operation_id(), &authenticated)
            .await?;
    assert_same_operation_identity(create_accepted, &create_terminal)?;

    let create_retry_ids = [fresh_request_id_bytes()?, fresh_request_id_bytes()?];
    if create_retry_ids[0] == create_retry_ids[1] {
        return Err(test_failure(
            "two public backup retries reused a transport RequestId",
        ));
    }
    for request_id in create_retry_ids {
        // A repeat is answered from its published receipt before the slot is
        // consulted, so it never waits for the finished task (ADR-0389
        // Amendment 2): one attempt resolves it.
        let response = bounded_rpc(
            "terminal CreateOfflineBackup retry",
            client.create_offline_backup(
                create_backup_request(request_id, create_operation.operation_id(), &backup_name),
                &authenticated,
            ),
        )
        .await?;
        let operation = require_started_operation(
            response.disposition,
            response.operation.as_ref(),
            v1::OfflineMaintenanceStartDisposition::Terminal,
            create_operation.operation_id(),
            v1::OfflineMaintenanceOperationKind::CreateBackup,
            &backup_name,
            v1::OfflineMaintenancePhase::Succeeded,
        )?;
        if operation != &create_terminal {
            return Err(test_failure(
                "a repeated backup start did not resolve the immutable terminal receipt",
            ));
        }
    }

    let old_suffix = bounded_rpc(
        "AllocateBudget after backup",
        client.execute_generated(&allocate_suffix, one_attempt(), &authenticated),
    )
    .await?;
    if old_suffix.response().status
        != v1::execute_command_response::CompletionStatus::Committed as i32
        || old_suffix.response().commit_sequence != 2
    {
        return Err(test_failure(
            "the post-backup suffix was not committed at sequence 2",
        ));
    }
    let AllocateBudgetOutcome::Allocated { budget, .. } = old_suffix.outcome() else {
        return Err(test_failure("AllocateBudget did not create the old suffix"));
    };
    if budget.allocated_amount.minor_units() != ALLOCATED_MINOR_UNITS {
        return Err(test_failure(
            "the old suffix did not contain the expected allocation",
        ));
    }
    let entity_in_old_suffix = found_entity(
        bounded_rpc(
            "entity read in old suffix",
            client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    if entity_in_old_suffix.entity_version != 2 || entity_in_old_suffix == entity_at_backup {
        return Err(test_failure(
            "the post-backup write did not create a distinct version 2 entity",
        ));
    }
    let old_outcome = found_outcome(
        bounded_rpc(
            "old suffix outcome lookup",
            client.get_outcome(
                allocate_suffix.outcome_request(generate_request_id()?)?,
                &authenticated,
            ),
        )
        .await?,
    )?;
    if old_outcome.commit_sequence != 2 {
        return Err(test_failure(
            "the old suffix outcome did not identify commit 2",
        ));
    }

    let restore_operation = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    );
    let restore_started = bounded_rpc(
        "public RestoreOfflineBackup",
        client.restore_offline_backup_with_retry(&restore_operation, one_attempt(), &authenticated),
    )
    .await?;
    let restore_accepted = require_started_operation(
        restore_started.disposition,
        restore_started.operation.as_ref(),
        v1::OfflineMaintenanceStartDisposition::Accepted,
        restore_operation.operation_id(),
        v1::OfflineMaintenanceOperationKind::RestoreBackup,
        &backup_name,
        v1::OfflineMaintenancePhase::Draining,
    )?;
    drop(client);

    let ready_after_restore = process.wait_for_ready_address(MAINTENANCE_TIMEOUT)?;
    if ready_after_restore != address {
        return Err(test_failure(
            "riffdbd rebound restored readiness at a different address",
        ));
    }
    let mut client = connect(ready_after_restore).await?;
    let restore_terminal = poll_terminal_operation(
        &mut client,
        restore_operation.operation_id(),
        &authenticated,
    )
    .await?;
    assert_same_operation_identity(restore_accepted, &restore_terminal)?;
    assert_authenticated_frontier(&mut client, &authenticated, 1).await?;

    let entity_after_restore = found_entity(
        bounded_rpc(
            "entity read after restore",
            client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    if entity_after_restore != entity_at_backup {
        return Err(test_failure(
            "restore did not return the authoritative entity to the backup frontier",
        ));
    }
    let removed_outcome = bounded_rpc(
        "destroyed suffix outcome lookup",
        client.get_outcome(
            allocate_suffix.outcome_request(generate_request_id()?)?,
            &authenticated,
        ),
    )
    .await?;
    if !matches!(
        removed_outcome.result,
        Some(v1::get_outcome_response::Result::NotFound(_))
    ) {
        return Err(test_failure(
            "restore retained an outcome from the destroyed history suffix",
        ));
    }

    let reused_suffix = bounded_rpc(
        "same-key AllocateBudget after rewind",
        client.execute_generated(&allocate_suffix, one_attempt(), &authenticated),
    )
    .await?;
    if reused_suffix.response().status
        != v1::execute_command_response::CompletionStatus::Committed as i32
        || reused_suffix.response().commit_sequence != 2
    {
        return Err(test_failure(
            "the destroyed idempotency row and commit sequence were not reusable after rewind",
        ));
    }
    let AllocateBudgetOutcome::Allocated { budget, .. } = reused_suffix.outcome() else {
        return Err(test_failure(
            "same-key AllocateBudget did not execute after rewind",
        ));
    };
    if budget.allocated_amount.minor_units() != ALLOCATED_MINOR_UNITS {
        return Err(test_failure(
            "the reused suffix contained the wrong authoritative allocation",
        ));
    }
    let entity_in_reused_suffix = found_entity(
        bounded_rpc(
            "entity read in reused suffix",
            client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    if entity_in_reused_suffix.entity_version != 2 {
        return Err(test_failure(
            "the restored allocator did not reuse entity version 2",
        ));
    }

    let restore_retry_ids = [fresh_request_id_bytes()?, fresh_request_id_bytes()?];
    if restore_retry_ids[0] == restore_retry_ids[1] {
        return Err(test_failure(
            "two public restore retries reused a transport RequestId",
        ));
    }
    for request_id in restore_retry_ids {
        let response = bounded_rpc(
            "terminal RestoreOfflineBackup retry",
            client.restore_offline_backup(
                restore_backup_request(request_id, restore_operation.operation_id(), &backup_name),
                &authenticated,
            ),
        )
        .await?;
        let operation = require_started_operation(
            response.disposition,
            response.operation.as_ref(),
            v1::OfflineMaintenanceStartDisposition::Terminal,
            restore_operation.operation_id(),
            v1::OfflineMaintenanceOperationKind::RestoreBackup,
            &backup_name,
            v1::OfflineMaintenancePhase::Succeeded,
        )?;
        if operation != &restore_terminal {
            return Err(test_failure(
                "a repeated restore start did not resolve the immutable terminal receipt",
            ));
        }
    }
    assert_authenticated_frontier(&mut client, &authenticated, 2).await?;
    let entity_after_terminal_retries = found_entity(
        bounded_rpc(
            "entity read after terminal restore retries",
            client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    if entity_after_terminal_retries != entity_in_reused_suffix {
        return Err(test_failure(
            "a terminal same-operation retry repeated the destructive restore",
        ));
    }

    drop(client);
    process.shutdown_cleanly()?;
    let database_id_after_restore = probe_database_id_offline(&database_path)?;
    if database_id_after_restore != database_id_before_backup {
        return Err(test_failure(
            "restore changed the permanent DatabaseId stored in the backup",
        ));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_only_recovery_denies_bad_credentials_and_restores_empty_or_corrupt_targets()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
    let backup_root = temporary.path().join("backups");
    let capability_keys_path = temporary.path().join("capability.keys");
    let idempotency_keys_path = temporary.path().join("idempotency.keys");
    let bootstrap_path = temporary.path().join("bootstrap.credential");

    write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
    let generated_bootstrap =
        generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    write_protected_file(
        &bootstrap_path,
        generated_bootstrap.render_document().expose_secret(),
    )?;
    drop(generated_bootstrap);
    let retained_bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
    let authenticated = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    let mut seed_process = ServerProcess::spawn(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let seed_address = seed_process.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    let mut seed_client = connect(seed_address).await?;
    assert_bootstrap_created(
        bounded_rpc(
            "recovery fixture bootstrap",
            seed_client.create_bootstrap_capability(
                bootstrap_request(&retained_bootstrap)?,
                &bootstrap_metadata(&retained_bootstrap)?,
            ),
        )
        .await?,
    )?;
    assert_contract_activated(
        bounded_rpc(
            "recovery fixture deployment",
            seed_client.deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: BUDGET_CONTRACT.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &authenticated,
            ),
        )
        .await?,
    )?;
    let recovery_seed = CreateBudget {
        idempotency_key: "wp155-recovery-seed".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };
    let seeded = bounded_rpc(
        "recovery fixture command",
        seed_client.execute_generated(&recovery_seed, one_attempt(), &authenticated),
    )
    .await?;
    if seeded.response().status != v1::execute_command_response::CompletionStatus::Committed as i32
        || seeded.response().commit_sequence != 1
    {
        return Err(test_failure(
            "recovery fixture command did not establish frontier 1",
        ));
    }

    let backup_name = BackupNameV1::new("recovery-source")?;
    let create = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
    );
    let accepted = bounded_rpc(
        "recovery fixture backup",
        seed_client.create_offline_backup_with_retry(&create, one_attempt(), &authenticated),
    )
    .await?;
    require_started_operation(
        accepted.disposition,
        accepted.operation.as_ref(),
        v1::OfflineMaintenanceStartDisposition::Accepted,
        create.operation_id(),
        v1::OfflineMaintenanceOperationKind::CreateBackup,
        &backup_name,
        v1::OfflineMaintenancePhase::Draining,
    )?;
    poll_terminal_operation(&mut seed_client, create.operation_id(), &authenticated).await?;
    drop(seed_client);
    seed_process.shutdown_cleanly()?;
    let expected_database_id = probe_database_id_offline(&database_path)?;

    fs::remove_file(&database_path)?;
    let recovery_address = reserve_loopback_address()?;
    let mut empty_process = ServerProcess::spawn_at(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
        recovery_address,
    )?;
    let mut empty_client = connect_eventually(recovery_address).await?;
    let empty_restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
        OfflineMaintenanceReplacementConfirmation::NotProvided,
    );
    let denied_credential =
        generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS + 1, &SystemEntropy)?;
    let denied_metadata = CallMetadata::authenticated(bearer_credential(&denied_credential)?);
    require_staged_authentication_denial(&mut empty_client, &empty_restore, &denied_metadata)
        .await?;
    let empty_result = bounded_rpc(
        "empty-target staged recovery retry",
        empty_client.restore_offline_backup_with_retry(
            &empty_restore,
            retry_attempts(),
            &authenticated,
        ),
    )
    .await?;
    require_started_operation(
        empty_result.disposition,
        empty_result.operation.as_ref(),
        v1::OfflineMaintenanceStartDisposition::Terminal,
        empty_restore.operation_id(),
        v1::OfflineMaintenanceOperationKind::RestoreBackup,
        &backup_name,
        v1::OfflineMaintenancePhase::Succeeded,
    )?;
    drop(empty_client);
    if empty_process.wait_for_ready_address(MAINTENANCE_TIMEOUT)? != recovery_address {
        return Err(test_failure(
            "empty-target recovery did not reactivate the configured listener",
        ));
    }
    let mut ready_client = connect(recovery_address).await?;
    assert_authenticated_frontier(&mut ready_client, &authenticated, 1).await?;
    drop(ready_client);
    empty_process.shutdown_cleanly()?;
    if probe_database_id_offline(&database_path)? != expected_database_id {
        return Err(test_failure(
            "empty-target recovery changed the backup DatabaseId",
        ));
    }

    let mut corrupt = OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(&database_path)?;
    corrupt.write_all(b"not-a-riffdb-database")?;
    corrupt.sync_all()?;
    drop(corrupt);
    let corrupt_address = reserve_loopback_address()?;
    let mut corrupt_process = ServerProcess::spawn_at(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
        corrupt_address,
    )?;
    let mut corrupt_client = connect_eventually(corrupt_address).await?;
    let corrupt_restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    );
    let corrupt_result = restore_eventually(
        &mut corrupt_client,
        corrupt_restore.operation_id(),
        &backup_name,
        &authenticated,
    )
    .await?;
    require_started_operation(
        corrupt_result.disposition,
        corrupt_result.operation.as_ref(),
        v1::OfflineMaintenanceStartDisposition::Terminal,
        corrupt_restore.operation_id(),
        v1::OfflineMaintenanceOperationKind::RestoreBackup,
        &backup_name,
        v1::OfflineMaintenancePhase::Succeeded,
    )?;
    drop(corrupt_client);
    if corrupt_process.wait_for_ready_address(MAINTENANCE_TIMEOUT)? != corrupt_address {
        return Err(test_failure(
            "corrupt-target recovery did not reactivate the configured listener",
        ));
    }
    let mut ready_client = connect(corrupt_address).await?;
    assert_authenticated_frontier(&mut ready_client, &authenticated, 1).await?;
    drop(ready_client);
    corrupt_process.shutdown_cleanly()?;
    if probe_database_id_offline(&database_path)? != expected_database_id {
        return Err(test_failure(
            "corrupt-target recovery changed the backup DatabaseId",
        ));
    }
    Ok(())
}

// req: SEC-001, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery_restore_authorizes_before_staging_and_hides_missing_backup_names()
-> TestResult<()> {
    use std::os::unix::fs::PermissionsExt;

    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
    let backup_root = temporary.path().join("backups");
    let capability_keys_path = temporary.path().join("capability.keys");
    let idempotency_keys_path = temporary.path().join("idempotency.keys");
    let bootstrap_path = temporary.path().join("bootstrap.credential");

    write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
    let generated_bootstrap =
        generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    write_protected_file(
        &bootstrap_path,
        generated_bootstrap.render_document().expose_secret(),
    )?;
    drop(generated_bootstrap);
    let retained_bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
    let authenticated = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    let mut seed_process = ServerProcess::spawn(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let seed_address = seed_process.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    let mut seed_client = connect(seed_address).await?;
    assert_bootstrap_created(
        bounded_rpc(
            "recovery auth fixture bootstrap",
            seed_client.create_bootstrap_capability(
                bootstrap_request(&retained_bootstrap)?,
                &bootstrap_metadata(&retained_bootstrap)?,
            ),
        )
        .await?,
    )?;
    assert_contract_activated(
        bounded_rpc(
            "recovery auth fixture deployment",
            seed_client.deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: BUDGET_CONTRACT.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &authenticated,
            ),
        )
        .await?,
    )?;
    let recovery_seed = CreateBudget {
        idempotency_key: "f42-recovery-seed".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };
    let seeded = bounded_rpc(
        "recovery auth fixture command",
        seed_client.execute_generated(&recovery_seed, one_attempt(), &authenticated),
    )
    .await?;
    assert_eq!(
        seeded.response().status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    let backup_name = BackupNameV1::new("recovery-source")?;
    let create = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
    );
    let _ = bounded_rpc(
        "recovery auth fixture backup",
        seed_client.create_offline_backup_with_retry(&create, one_attempt(), &authenticated),
    )
    .await?;
    poll_terminal_operation(&mut seed_client, create.operation_id(), &authenticated).await?;
    drop(seed_client);
    seed_process.shutdown_cleanly()?;

    fs::remove_file(&database_path)?;
    let recovery_address = reserve_loopback_address()?;
    let mut recovery_process = ServerProcess::spawn_at(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
        recovery_address,
    )?;
    let mut recovery_client = connect_eventually(recovery_address).await?;
    let denied_credential =
        generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS + 1, &SystemEntropy)?;
    let denied_metadata = CallMetadata::authenticated(bearer_credential(&denied_credential)?);

    // 1. Missing backup name with an unauthorized credential must return the
    // exact same AuthorizationDenied refusal as an existing backup name.
    let missing_restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        BackupNameV1::new("no-such-backup")?,
        OfflineMaintenanceReplacementConfirmation::NotProvided,
    );
    require_staged_authentication_denial(&mut recovery_client, &missing_restore, &denied_metadata)
        .await?;

    // 2. Existing backup name with an unauthorized credential must fail before
    // staging any backup copy into the staged directory.
    let staged_dir = backup_root.join("staged");
    let _ = fs::create_dir_all(&staged_dir);
    fs::set_permissions(&staged_dir, std::fs::Permissions::from_mode(0o500))?;
    let existing_restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
        OfflineMaintenanceReplacementConfirmation::NotProvided,
    );
    let existing_denial = require_staged_authentication_denial(
        &mut recovery_client,
        &existing_restore,
        &denied_metadata,
    )
    .await;
    fs::set_permissions(&staged_dir, std::fs::Permissions::from_mode(0o700))?;
    existing_denial?;

    // 3. Legitimate disaster recovery with the valid credential still succeeds.
    let valid_restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
        OfflineMaintenanceReplacementConfirmation::NotProvided,
    );
    let restored = bounded_rpc(
        "legitimate disaster recovery restore",
        recovery_client.restore_offline_backup_with_retry(
            &valid_restore,
            retry_attempts(),
            &authenticated,
        ),
    )
    .await?;
    require_started_operation(
        restored.disposition,
        restored.operation.as_ref(),
        v1::OfflineMaintenanceStartDisposition::Terminal,
        valid_restore.operation_id(),
        v1::OfflineMaintenanceOperationKind::RestoreBackup,
        &backup_name,
        v1::OfflineMaintenancePhase::Succeeded,
    )?;
    drop(recovery_client);
    if recovery_process.wait_for_ready_address(MAINTENANCE_TIMEOUT)? != recovery_address {
        return Err(test_failure(
            "disaster recovery restore did not reactivate listener",
        ));
    }
    recovery_process.shutdown_cleanly()?;
    Ok(())
}

// A restore that names a backup the root does not hold (an operator typo), or
// a retired name, is refused before any receipt as the non-retryable
// validation failure, whether it restores the backup alone or replays an
// archive onto it. Neither drains the database: the same connection keeps
// answering, and the live database still takes later backups and restarts.
// req: REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_restore_of_a_missing_backup_name_keeps_backups_and_restart_working() -> TestResult<()>
{
    let temporary = TemporaryDirectory::new()?;
    let ReadyFixture {
        mut process,
        mut client,
        authenticated,
        ..
    } = ready_fixture(&temporary).await?;

    // A typo is refused before any receipt as the non-retryable validation
    // failure; no operation exists for it afterwards.
    refuse_restore_without_receipt(
        &mut client,
        &authenticated,
        BackupNameV1::new("no-such-backup")?,
        riffdb_errors::ValidationCode::NotFound,
    )
    .await?;
    refuse_archive_restore_without_receipt(
        &mut client,
        &authenticated,
        BackupNameV1::new("no-such-backup")?,
        riffdb_errors::ValidationCode::NotFound,
    )
    .await?;

    // A retired name is refused the same way.
    let retired = BackupNameV1::new("retired-before-restore")?;
    let create = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        retired.clone(),
    );
    let _ = bounded_rpc(
        "CreateOfflineBackup to retire before a restore",
        client.create_offline_backup_with_retry(&create, one_attempt(), &authenticated),
    )
    .await?;
    poll_terminal_operation(&mut client, create.operation_id(), &authenticated).await?;
    let retire = RetireOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        retired.clone(),
    );
    let _ = bounded_rpc(
        "RetireOfflineBackup before a restore",
        client.retire_offline_backup_with_retry(&retire, one_attempt(), &authenticated),
    )
    .await?;
    // Retirement is offline: the listener closes and reopens around it.
    drop(client);
    let address = process.wait_for_ready_address(MAINTENANCE_TIMEOUT)?;
    let mut client = connect_eventually(address).await?;
    let operation = poll_until_terminal(&mut client, retire.operation_id(), &authenticated).await?;
    if operation.phase != v1::OfflineMaintenancePhase::Succeeded as i32 {
        return Err(test_failure("the backup was not retired"));
    }
    refuse_restore_without_receipt(
        &mut client,
        &authenticated,
        retired.clone(),
        riffdb_errors::ValidationCode::Retired,
    )
    .await?;
    refuse_archive_restore_without_receipt(
        &mut client,
        &authenticated,
        retired,
        riffdb_errors::ValidationCode::Retired,
    )
    .await?;

    let after = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        BackupNameV1::new("after-missing-restore")?,
    );
    let _ = bounded_rpc(
        "CreateOfflineBackup after a missing-name restore",
        client.create_offline_backup_with_retry(&after, one_attempt(), &authenticated),
    )
    .await?;
    poll_terminal_operation(&mut client, after.operation_id(), &authenticated).await?;
    drop(client);
    process.shutdown_cleanly()?;

    let mut restarted = ServerProcess::spawn(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("backups"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    restarted.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    restarted.shutdown_cleanly()?;
    Ok(())
}

// ADR-0050 amendment (backup name refusals and failed retirement): a
// retirement that failed closed before it moved the backup does not consume
// the name. After a restart the backup is still restorable by name and can be
// retired again; only the retirement that moved it consumes the name.
// req: REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retirement_failed_before_its_move_leaves_the_backup_restorable_and_retirable()
-> TestResult<()> {
    use riffdb_storage_api::{
        OfflineBackupRetirementEvidenceV2, OfflineMaintenanceAdmissionV1,
        OfflineMaintenanceReceiptFailureV1, OfflineMaintenanceReceiptPersistencePort as _,
        OfflineMaintenanceReceiptPhaseV1, OfflineMaintenanceReceiptTransitionV1,
        OfflineMaintenanceReceiptV2,
    };
    use riffdb_types::{
        ActorId, ActorKind, CapabilityId, OfflineMaintenanceOperationKind,
        offline_maintenance_input_hash,
    };

    let temporary = TemporaryDirectory::new()?;
    let ReadyFixture {
        mut process,
        mut client,
        authenticated,
        ..
    } = ready_fixture(&temporary).await?;
    let name = BackupNameV1::new("retire-failed-unmoved")?;
    let create =
        CreateOfflineBackup::new(generate_offline_maintenance_operation_id()?, name.clone());
    let _ = bounded_rpc(
        "CreateOfflineBackup before a failed retirement",
        client.create_offline_backup_with_retry(&create, one_attempt(), &authenticated),
    )
    .await?;
    poll_terminal_operation(&mut client, create.operation_id(), &authenticated).await?;
    drop(client);
    process.shutdown_cleanly()?;

    // A retirement that failed closed while draining, before any rename: the
    // durable state F-139 names "backup still in named location".
    let database = temporary.path().join("riffdb.redb");
    let backups = temporary.path().join("backups");
    {
        let (mut storage, _) =
            riffdb_storage_redb::RedbMaintenanceStorage::open(&database, &backups)?;
        let (originating_create, manifest) = storage.prepare_backup_retirement(&name)?;
        let mut failed = OfflineMaintenanceReceiptV2::accepted_retirement(
            generate_offline_maintenance_operation_id()?,
            name.clone(),
            offline_maintenance_input_hash(
                OfflineMaintenanceOperationKind::RetireBackup,
                &name,
                OfflineMaintenanceReplacementConfirmation::NotProvided,
            ),
            OfflineMaintenanceAdmissionV1::new(
                ActorId::new("operator")?,
                ActorKind::Human,
                CapabilityId::from_unix_milliseconds_and_random(3, [0x33; 10])?,
                None,
            ),
            OfflineBackupRetirementEvidenceV2::new(originating_create, manifest),
        )?;
        storage.create_or_read_retire_receipt(&failed)?;
        failed.advance(OfflineMaintenanceReceiptTransitionV1::phase(
            OfflineMaintenanceReceiptPhaseV1::Draining,
        ))?;
        failed.advance(OfflineMaintenanceReceiptTransitionV1::failed(
            OfflineMaintenanceReceiptFailureV1::QuiescenceFailed,
        ))?;
        storage.replace_retire_receipt(&failed)?;
    }

    let mut process = ServerProcess::spawn(
        &database,
        &backups,
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    let address = process.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    let mut client = connect_eventually(address).await?;

    // The backup is still restorable by its name.
    let restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        name.clone(),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    );
    let _ = bounded_rpc(
        "RestoreOfflineBackup after a failed unmoved retirement",
        client.restore_offline_backup_with_retry(&restore, one_attempt(), &authenticated),
    )
    .await?;
    drop(client);
    let address = process.wait_for_ready_address(MAINTENANCE_TIMEOUT)?;
    let mut client = connect_eventually(address).await?;
    let restored = poll_until_terminal(&mut client, restore.operation_id(), &authenticated).await?;
    if restored.phase != v1::OfflineMaintenancePhase::Succeeded as i32 {
        return Err(test_failure(format!(
            "the backup of a failed unmoved retirement did not restore: {restored:?}"
        )));
    }

    // A second retirement is admitted and moves the backup.
    let retire =
        RetireOfflineBackup::new(generate_offline_maintenance_operation_id()?, name.clone());
    let _ = bounded_rpc(
        "RetireOfflineBackup after a failed unmoved retirement",
        client.retire_offline_backup_with_retry(&retire, one_attempt(), &authenticated),
    )
    .await?;
    drop(client);
    let address = process.wait_for_ready_address(MAINTENANCE_TIMEOUT)?;
    let mut client = connect_eventually(address).await?;
    let retired = poll_until_terminal(&mut client, retire.operation_id(), &authenticated).await?;
    if retired.phase != v1::OfflineMaintenancePhase::Succeeded as i32 {
        return Err(test_failure(format!(
            "the second retirement failed: {retired:?}"
        )));
    }

    // Only now is the name consumed.
    refuse_restore_without_receipt(
        &mut client,
        &authenticated,
        name,
        riffdb_errors::ValidationCode::Retired,
    )
    .await?;
    drop(client);
    process.shutdown_cleanly()?;

    let mut restarted = ServerProcess::spawn(
        &database,
        &backups,
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    restarted.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    restarted.shutdown_cleanly()?;
    Ok(())
}

/// Starts a restore of `backup_name` and asserts the non-retryable validation
/// refusal, with no operation receipt written for its operation ID.
async fn refuse_restore_without_receipt(
    client: &mut RiffDbClient,
    authenticated: &CallMetadata,
    backup_name: BackupNameV1,
    cause: riffdb_errors::ValidationCode,
) -> TestResult<()> {
    let restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name,
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    );
    let answer = timeout(
        RPC_TIMEOUT,
        client.restore_offline_backup_with_retry(&restore, one_attempt(), authenticated),
    )
    .await
    .map_err(|_| test_failure("RestoreOfflineBackup of an unusable name timed out"))?;
    expect_name_refusal("RestoreOfflineBackup", answer.map(drop), cause)?;
    expect_no_receipt(client, restore.operation_id(), authenticated).await
}

/// Starts an archive restore onto `backup_name` and asserts the same
/// non-retryable validation refusal at `backup_name` (field 3 of
/// `RestoreArchivedBackupRequest`), with no operation receipt written.
async fn refuse_archive_restore_without_receipt(
    client: &mut RiffDbClient,
    authenticated: &CallMetadata,
    backup_name: BackupNameV1,
    cause: riffdb_errors::ValidationCode,
) -> TestResult<()> {
    let operation_id = generate_offline_maintenance_operation_id()?;
    let answer =
        timeout(
            RPC_TIMEOUT,
            client.restore_archived_backup(
                v1::RestoreArchivedBackupRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: operation_id.into_bytes().to_vec(),
                    backup_name: backup_name.as_str().to_owned(),
                    replacement_confirmation:
                        v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
                            as i32,
                    archive_name: "nightly-archive".to_owned(),
                    stop_at_sequence: None,
                },
                authenticated,
            ),
        )
        .await
        .map_err(|_| test_failure("RestoreArchivedBackup of an unusable name timed out"))?;
    expect_name_refusal("RestoreArchivedBackup", answer.map(drop), cause)?;
    expect_no_receipt(client, operation_id, authenticated).await
}

/// Asserts the ADR-0050 backup-name refusal: the non-retryable validation
/// failure with one value-free issue naming `cause` at the request's
/// `backup_name` (field 3).
fn expect_name_refusal(
    rpc: &str,
    answer: Result<(), ClientError>,
    cause: riffdb_errors::ValidationCode,
) -> TestResult<()> {
    expect_refusal_at_field(rpc, answer, cause, 3)
}

/// Asserts the non-retryable validation failure with one value-free issue
/// naming `cause` at request field `field`.
fn expect_refusal_at_field(
    rpc: &str,
    answer: Result<(), ClientError>,
    cause: riffdb_errors::ValidationCode,
    field: u32,
) -> TestResult<()> {
    let Err(ClientError::Public(error)) = answer else {
        return Err(test_failure(format!(
            "{rpc} of an unusable name was not refused: {answer:?}"
        )));
    };
    let riffdb_errors::PublicErrorDetails::Validation(issues) = error.details() else {
        return Err(test_failure(format!(
            "{rpc} of an unusable name was not a validation refusal: {error:?}"
        )));
    };
    let [issue] = issues.as_slice() else {
        return Err(test_failure(format!(
            "{rpc} refusal carried {} issues",
            issues.as_slice().len()
        )));
    };
    let at_field = matches!(
        issue.path().segments(),
        [riffdb_errors::ValidationPathSegment::Field(at)] if at.get() == field
    );
    if error.kind() != PublicErrorKind::Validation || issue.code() != cause || !at_field {
        return Err(test_failure(format!(
            "{rpc} refusal was not {} at field {field}: {error:?}",
            cause.code()
        )));
    }
    Ok(())
}

/// Asserts that no operation receipt exists for `operation_id`.
async fn expect_no_receipt(
    client: &mut RiffDbClient,
    operation_id: OfflineMaintenanceOperationId,
    authenticated: &CallMetadata,
) -> TestResult<()> {
    let response = bounded_rpc(
        "GetOfflineMaintenanceOperation of a refused start",
        client.get_offline_maintenance_operation(
            v1::GetOfflineMaintenanceOperationRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: operation_id.into_bytes().to_vec(),
            },
            authenticated,
        ),
    )
    .await?;
    if !matches!(
        response.result,
        Some(v1::get_offline_maintenance_operation_response::Result::NotFound(_))
    ) {
        return Err(test_failure("a refused start wrote an operation receipt"));
    }
    Ok(())
}

// ADR-0050 archive-name amendment, decisions 6 to 8: on a ready database, an
// archive restore of a published backup that names an archive the database
// does not configure (a typo) is refused at admission as the non-retryable
// `not_found` at `archive_name`, before any receipt or drain. The same
// connection keeps serving, and the database restarts cleanly. Before the
// amendment the restore wrote a receipt, drained the database offline and
// then failed closed as `artifact_unavailable`.
// req: REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archive_restore_naming_an_unconfigured_archive_is_refused_before_any_receipt_or_drain()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let ReadyFixture {
        mut process,
        mut client,
        authenticated,
        ..
    } = ready_fixture(&temporary).await?;
    let published = BackupNameV1::new("good-backup")?;
    let create = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        published.clone(),
    );
    let _ = bounded_rpc(
        "CreateOfflineBackup before an archive restore",
        client.create_offline_backup_with_retry(&create, one_attempt(), &authenticated),
    )
    .await?;
    poll_terminal_operation(&mut client, create.operation_id(), &authenticated).await?;

    let operation_id = generate_offline_maintenance_operation_id()?;
    let answer =
        timeout(
            RPC_TIMEOUT,
            client.restore_archived_backup(
                v1::RestoreArchivedBackupRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: operation_id.into_bytes().to_vec(),
                    backup_name: published.as_str().to_owned(),
                    replacement_confirmation:
                        v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
                            as i32,
                    archive_name: "nightyl".to_owned(),
                    stop_at_sequence: None,
                },
                &authenticated,
            ),
        )
        .await
        .map_err(|_| test_failure("RestoreArchivedBackup of an unconfigured archive timed out"))?;
    expect_refusal_at_field(
        "RestoreArchivedBackup",
        answer.map(drop),
        riffdb_errors::ValidationCode::NotFound,
        5,
    )?;
    // The same connection answers: nothing drained or rebound the listener.
    expect_no_receipt(&mut client, operation_id, &authenticated).await?;
    let restore = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        published.clone(),
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget,
    );
    let _ = bounded_rpc(
        "RestoreOfflineBackup after a refused archive restore",
        client.restore_offline_backup_with_retry(&restore, one_attempt(), &authenticated),
    )
    .await?;
    drop(client);
    let address = process.wait_for_ready_address(MAINTENANCE_TIMEOUT)?;
    let mut client = connect_eventually(address).await?;
    let restored = poll_until_terminal(&mut client, restore.operation_id(), &authenticated).await?;
    if restored.phase != v1::OfflineMaintenancePhase::Succeeded as i32 {
        return Err(test_failure(format!(
            "the backup did not restore after a refused archive restore: {restored:?}"
        )));
    }
    drop(client);
    process.shutdown_cleanly()?;

    let mut restarted = ServerProcess::spawn(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("backups"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    restarted.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    restarted.shutdown_cleanly()?;

    // Decision 10: recovery mode keeps the uniform staged-authorization
    // denial (ADR-0404 Amendment 2 decision 2, F-42). With the live store
    // lost, an unconfigured archive name gets exactly the answer a missing
    // backup name gets, never `not_found` at `archive_name`, and writes no
    // receipt; recovery stays open.
    fs::remove_file(temporary.path().join("riffdb.redb"))?;
    let receipts = temporary.path().join("backups/.maintenance/receipts");
    let receipts_before = directory_listing(&receipts)?;
    let recovery_address = reserve_loopback_address()?;
    let mut recovery = ServerProcess::spawn_at(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("backups"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
        recovery_address,
    )?;
    let mut client = connect_eventually(recovery_address).await?;
    let bootstrap = load_bootstrap_credential_file(&temporary.path().join("bootstrap.credential"))?;
    let missing_backup = recovery_archive_denial(
        recovery_address,
        &BackupNameV1::new("no-such-backup")?,
        "nightyl",
        bootstrap_token_text(&bootstrap)?,
    )
    .await?;
    let unconfigured_archive = recovery_archive_denial(
        recovery_address,
        &published,
        "nightyl",
        bootstrap_token_text(&bootstrap)?,
    )
    .await?;
    drop(bootstrap);
    // The uniform denial is byte-identical: the same gRPC code, message and
    // status details once each request's own operation identity is masked.
    if unconfigured_archive != missing_backup {
        return Err(test_failure(format!(
            "recovery mode did not deny an unconfigured archive name uniformly: \
             missing backup {missing_backup:?}, unconfigured archive {unconfigured_archive:?}"
        )));
    }
    if directory_listing(&receipts)? != receipts_before {
        return Err(test_failure(
            "a denied recovery archive restore wrote a receipt",
        ));
    }
    let recover = RestoreOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        published.clone(),
        OfflineMaintenanceReplacementConfirmation::NotProvided,
    );
    let recovered = bounded_rpc(
        "recovery restore after a denied archive restore",
        client.restore_offline_backup_with_retry(&recover, retry_attempts(), &authenticated),
    )
    .await?;
    require_started_operation(
        recovered.disposition,
        recovered.operation.as_ref(),
        v1::OfflineMaintenanceStartDisposition::Terminal,
        recover.operation_id(),
        v1::OfflineMaintenanceOperationKind::RestoreBackup,
        &published,
        v1::OfflineMaintenancePhase::Succeeded,
    )?;
    drop(client);
    recovery.wait_for_ready_address(MAINTENANCE_TIMEOUT)?;
    recovery.shutdown_cleanly()?;
    Ok(())
}

/// The sorted file names in `directory`, or none when it does not exist.
fn directory_listing(directory: &std::path::Path) -> TestResult<Vec<std::ffi::OsString>> {
    let mut names = match fs::read_dir(directory) {
        Ok(entries) => entries
            .map(|entry| entry.map(|entry| entry.file_name()))
            .collect::<Result<Vec<_>, _>>()?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    names.sort();
    Ok(names)
}

/// The wire form of a refused recovery-mode archive restore: its gRPC code,
/// message and status details, with the request's operation identity masked.
#[derive(Debug, PartialEq, Eq)]
struct RecoveryDenial {
    code: tonic::Code,
    message: String,
    details: Vec<u8>,
}

/// Starts a recovery-mode archive restore of `backup_name` from
/// `archive_name` over a raw gRPC channel and returns its refusal exactly as
/// sent, waiting out the recovery port's startup. The checked public error
/// must be the staged-authorization denial.
async fn recovery_archive_denial(
    address: SocketAddr,
    backup_name: &BackupNameV1,
    archive_name: &str,
    token: &str,
) -> TestResult<RecoveryDenial> {
    let authorization: tonic::metadata::MetadataValue<tonic::metadata::Ascii> =
        format!("Bearer {token}").parse()?;
    timeout(PROCESS_START_TIMEOUT, async {
        let mut attempt = 0_u32;
        loop {
            let operation_id = generate_offline_maintenance_operation_id()?.into_bytes();
            let Ok(channel) = Endpoint::from_shared(format!("http://{address}"))?
                .connect_timeout(RPC_TIMEOUT)
                .timeout(RPC_TIMEOUT)
                .connect()
                .await
            else {
                startup_backoff(&mut attempt).await;
                continue;
            };
            let mut grpc = tonic::client::Grpc::new(channel);
            if grpc.ready().await.is_err() {
                startup_backoff(&mut attempt).await;
                continue;
            }
            let mut request = tonic::Request::new(v1::RestoreArchivedBackupRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: operation_id.to_vec(),
                backup_name: backup_name.as_str().to_owned(),
                replacement_confirmation: v1::OfflineMaintenanceReplacementConfirmation::Unspecified
                    as i32,
                archive_name: archive_name.to_owned(),
                stop_at_sequence: None,
            });
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
            let answer: Result<tonic::Response<v1::RestoreArchivedBackupResponse>, tonic::Status> =
                grpc.unary(
                    request,
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/riffdb.v1.AdminService/RestoreArchivedBackup",
                    ),
                    tonic_prost::ProstCodec::default(),
                )
                .await;
            let status = match answer {
                Ok(_) => {
                    return Err(test_failure(
                        "a recovery archive restore naming an unconfigured archive was accepted",
                    ));
                }
                Err(status) if status.code() == tonic::Code::Unavailable => {
                    startup_backoff(&mut attempt).await;
                    continue;
                }
                Err(status) => status,
            };
            match ClientError::from_status(status.clone()) {
                ClientError::Public(error)
                    if error.kind() == PublicErrorKind::AuthorizationDenied => {}
                other => {
                    return Err(test_failure(format!(
                        "a recovery archive restore was not the staged-authorization denial: \
                         {other:?}"
                    )));
                }
            }
            return Ok(RecoveryDenial {
                code: status.code(),
                message: status.message().to_owned(),
                details: masked(status.details(), &operation_id),
            });
        }
    })
    .await
    .map_err(|_| test_failure("a recovery archive restore was never answered"))?
}

/// Waits before retrying a call to a recovery port that is still starting:
/// 10 ms, doubling to at most 250 ms. The caller bounds the total wait.
async fn startup_backoff(attempt: &mut u32) {
    let delay = Duration::from_millis(10)
        .saturating_mul(1_u32 << (*attempt).min(5))
        .min(Duration::from_millis(250));
    *attempt = attempt.saturating_add(1);
    tokio::time::sleep(delay).await;
}

/// `bytes` with every occurrence of `identity` zeroed.
fn masked(bytes: &[u8], identity: &[u8]) -> Vec<u8> {
    let mut masked = bytes.to_vec();
    let mut index = 0;
    while !identity.is_empty() && index + identity.len() <= masked.len() {
        if masked[index..index + identity.len()] == *identity {
            masked[index..index + identity.len()].fill(0);
            index += identity.len();
        } else {
            index += 1;
        }
    }
    masked
}

// A name that already holds a published backup can never be created again.
// Refusing that start as the retryable `StorageUnavailable` sends an operator
// or a retrying client into a loop that can never succeed.
// req: REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_backup_of_a_published_name_is_not_a_retryable_storage_failure() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let ReadyFixture {
        mut process,
        mut client,
        authenticated,
        ..
    } = ready_fixture(&temporary).await?;

    let backup_name = BackupNameV1::new("published-once")?;
    let first = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        backup_name.clone(),
    );
    let _ = bounded_rpc(
        "first CreateOfflineBackup",
        client.create_offline_backup_with_retry(&first, one_attempt(), &authenticated),
    )
    .await?;
    poll_terminal_operation(&mut client, first.operation_id(), &authenticated).await?;

    // A new operation ID on the same published name is refused before any
    // receipt as `already_exists` at backup_name (ADR-0050 amendment,
    // decision 3).
    let duplicate_id = generate_offline_maintenance_operation_id()?;
    let answer = timeout(
        RPC_TIMEOUT,
        client.create_offline_backup(
            create_backup_request(fresh_request_id_bytes()?, duplicate_id, &backup_name),
            &authenticated,
        ),
    )
    .await
    .map_err(|_| test_failure("duplicate-name CreateOfflineBackup timed out"))?;
    expect_name_refusal(
        "CreateOfflineBackup",
        answer.map(drop),
        riffdb_errors::ValidationCode::AlreadyExists,
    )?;
    expect_no_receipt(&mut client, duplicate_id, &authenticated).await?;
    // A distinct name started right after is accepted: the refusal above was
    // the name, not the bounded wait for the first task's release.
    let distinct = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        BackupNameV1::new("distinct-name")?,
    );
    let distinct_started = bounded_rpc(
        "CreateOfflineBackup of a distinct name",
        client.create_offline_backup_with_retry(&distinct, one_attempt(), &authenticated),
    )
    .await?;
    if distinct_started.disposition != v1::OfflineMaintenanceStartDisposition::Accepted as i32 {
        return Err(test_failure("a distinct backup name was not accepted"));
    }
    poll_terminal_operation(&mut client, distinct.operation_id(), &authenticated).await?;
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

// Retiring a name that holds no backup (an operator typo) or a name already
// retired is a refusal of that one request. It must not fail the maintenance
// lifecycle closed or report an internal defect, and later backups and
// restarts keep working.
// req: REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retire_of_a_missing_or_retired_name_is_a_typed_refusal_that_keeps_serving()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let ReadyFixture {
        mut process,
        mut client,
        authenticated,
        ..
    } = ready_fixture(&temporary).await?;

    let published = BackupNameV1::new("retire-once")?;
    let create = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        published.clone(),
    );
    let _ = bounded_rpc(
        "CreateOfflineBackup to retire",
        client.create_offline_backup_with_retry(&create, one_attempt(), &authenticated),
    )
    .await?;
    poll_terminal_operation(&mut client, create.operation_id(), &authenticated).await?;
    let retire = RetireOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        published.clone(),
    );
    let _ = bounded_rpc(
        "RetireOfflineBackup of a published name",
        client.retire_offline_backup_with_retry(&retire, one_attempt(), &authenticated),
    )
    .await?;
    // Retirement is offline: the listener closes and reopens around it.
    drop(client);
    let address = process.wait_for_ready_address(MAINTENANCE_TIMEOUT)?;
    let mut client = connect_eventually(address).await?;
    let retired = poll_until_terminal(&mut client, retire.operation_id(), &authenticated).await?;
    if retired.phase != v1::OfflineMaintenancePhase::Succeeded as i32 {
        return Err(test_failure("the published backup was not retired"));
    }

    for (name, cause) in [
        (
            BackupNameV1::new("no-such-backup")?,
            riffdb_errors::ValidationCode::NotFound,
        ),
        (published, riffdb_errors::ValidationCode::Retired),
    ] {
        let refused = RetireOfflineBackup::new(generate_offline_maintenance_operation_id()?, name);
        let answer = timeout(
            RPC_TIMEOUT,
            client.retire_offline_backup_with_retry(&refused, one_attempt(), &authenticated),
        )
        .await
        .map_err(|_| test_failure("RetireOfflineBackup of an unusable name timed out"))?;
        expect_name_refusal("RetireOfflineBackup", answer.map(drop), cause)?;
        expect_no_receipt(&mut client, refused.operation_id(), &authenticated).await?;
    }

    let after = CreateOfflineBackup::new(
        generate_offline_maintenance_operation_id()?,
        BackupNameV1::new("after-refused-retire")?,
    );
    let _ = bounded_rpc(
        "CreateOfflineBackup after a refused retire",
        client.create_offline_backup_with_retry(&after, one_attempt(), &authenticated),
    )
    .await?;
    let operation = poll_until_terminal(&mut client, after.operation_id(), &authenticated).await?;
    if operation.phase != v1::OfflineMaintenancePhase::Succeeded as i32 {
        return Err(test_failure(
            "a backup after a refused retire did not succeed",
        ));
    }
    drop(client);
    process.shutdown_cleanly()?;

    let mut restarted = ServerProcess::spawn(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("backups"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    restarted.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    restarted.shutdown_cleanly()?;
    Ok(())
}

// ADR-0062 Amendments 1 to 3: a just-bootstrapped database with no contract
// authenticates every offline-maintenance RPC first. An unknown credential,
// or none, gets `UNAUTHENTICATED`; an authenticated caller gets the
// non-retryable `ContractMismatch` that names no version, before any
// receipt, read or authorization. Nothing is written, and the same create
// succeeds once the first contract deploys.
// req: REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_backup_of_a_bootstrapped_database_without_a_contract_is_never_retryable()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let ReadyFixture {
        mut process,
        mut client,
        authenticated,
        address,
    } = ready_fixture_with(&temporary, false).await?;

    let name = BackupNameV1::new("before-first-contract")?;
    let create_id = generate_offline_maintenance_operation_id()?;
    let restore_id = generate_offline_maintenance_operation_id()?;
    let archive_id = generate_offline_maintenance_operation_id()?;
    let retire_id = generate_offline_maintenance_operation_id()?;
    let scrub_id = generate_offline_maintenance_operation_id()?;
    let confirmation = v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget;

    let answer = timeout(
        RPC_TIMEOUT,
        client.create_offline_backup(
            create_backup_request(fresh_request_id_bytes()?, create_id, &name),
            &authenticated,
        ),
    )
    .await;
    expect_no_active_contract("CreateOfflineBackup", answer.map(|answer| answer.map(drop)))?;
    let answer = timeout(
        RPC_TIMEOUT,
        client.restore_offline_backup(
            v1::RestoreOfflineBackupRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: restore_id.into_bytes().to_vec(),
                backup_name: name.as_str().to_owned(),
                replacement_confirmation: confirmation as i32,
            },
            &authenticated,
        ),
    )
    .await;
    expect_no_active_contract(
        "RestoreOfflineBackup",
        answer.map(|answer| answer.map(drop)),
    )?;
    let answer = timeout(
        RPC_TIMEOUT,
        client.restore_archived_backup(
            v1::RestoreArchivedBackupRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: archive_id.into_bytes().to_vec(),
                backup_name: name.as_str().to_owned(),
                replacement_confirmation: confirmation as i32,
                archive_name: "before-first-contract".to_owned(),
                stop_at_sequence: None,
            },
            &authenticated,
        ),
    )
    .await;
    expect_no_active_contract(
        "RestoreArchivedBackup",
        answer.map(|answer| answer.map(drop)),
    )?;
    let answer = timeout(
        RPC_TIMEOUT,
        client.retire_offline_backup(
            v1::RetireOfflineBackupRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: retire_id.into_bytes().to_vec(),
                backup_name: name.as_str().to_owned(),
            },
            &authenticated,
        ),
    )
    .await;
    expect_no_active_contract("RetireOfflineBackup", answer.map(|answer| answer.map(drop)))?;
    let answer = timeout(
        RPC_TIMEOUT,
        client.start_offline_storage_scrub(
            v1::StartOfflineStorageScrubRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: scrub_id.into_bytes().to_vec(),
            },
            &authenticated,
        ),
    )
    .await;
    expect_no_active_contract(
        "StartOfflineStorageScrub",
        answer.map(|answer| answer.map(drop)),
    )?;
    let answer = timeout(
        RPC_TIMEOUT,
        client.get_offline_maintenance_operation(
            v1::GetOfflineMaintenanceOperationRequest {
                request_id: fresh_request_id_bytes()?,
                operation_id: create_id.into_bytes().to_vec(),
            },
            &authenticated,
        ),
    )
    .await;
    expect_no_active_contract(
        "GetOfflineMaintenanceOperation",
        answer.map(|answer| answer.map(drop)),
    )?;

    // Amendment 3: the refusal follows authentication. A credential the
    // database never issued, or none at all, gets `UNAUTHENTICATED` and
    // learns nothing about the contract, on the pre-admitted create and on
    // both restore routes' fallback answer. The operation identities are the
    // refused starts' own, so the receipt check below covers these too.
    let stranger = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS + 1, &SystemEntropy)?;
    let stranger = format!("Bearer {}", bootstrap_token_text(&stranger)?);
    for (caller, authorization) in [
        ("an unknown credential", Some(stranger.as_str())),
        ("no credential", None),
    ] {
        let answer = timeout(
            RPC_TIMEOUT,
            raw_admin_call::<_, v1::CreateOfflineBackupResponse>(
                address,
                "/riffdb.v1.AdminService/CreateOfflineBackup",
                create_backup_request(fresh_request_id_bytes()?, create_id, &name),
                authorization,
            ),
        )
        .await;
        expect_unauthenticated(
            &format!("CreateOfflineBackup with {caller}"),
            answer.map(|answer| answer.map(drop)),
        )?;
        let answer = timeout(
            RPC_TIMEOUT,
            raw_admin_call::<_, v1::RestoreOfflineBackupResponse>(
                address,
                "/riffdb.v1.AdminService/RestoreOfflineBackup",
                v1::RestoreOfflineBackupRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: restore_id.into_bytes().to_vec(),
                    backup_name: name.as_str().to_owned(),
                    replacement_confirmation: confirmation as i32,
                },
                authorization,
            ),
        )
        .await;
        expect_unauthenticated(
            &format!("RestoreOfflineBackup with {caller}"),
            answer.map(|answer| answer.map(drop)),
        )?;
        let answer = timeout(
            RPC_TIMEOUT,
            raw_admin_call::<_, v1::RestoreArchivedBackupResponse>(
                address,
                "/riffdb.v1.AdminService/RestoreArchivedBackup",
                v1::RestoreArchivedBackupRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: archive_id.into_bytes().to_vec(),
                    backup_name: name.as_str().to_owned(),
                    replacement_confirmation: confirmation as i32,
                    archive_name: "before-first-contract".to_owned(),
                    stop_at_sequence: None,
                },
                authorization,
            ),
        )
        .await;
        expect_unauthenticated(
            &format!("RestoreArchivedBackup with {caller}"),
            answer.map(|answer| answer.map(drop)),
        )?;
    }

    // Deploy the first contract: nothing was written for any refusal, and
    // the same create now succeeds.
    assert_contract_activated(
        bounded_rpc(
            "first contract deployment",
            client.deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: BUDGET_CONTRACT.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &authenticated,
            ),
        )
        .await?,
    )?;
    for operation_id in [create_id, restore_id, archive_id, retire_id, scrub_id] {
        let response = bounded_rpc(
            "GetOfflineMaintenanceOperation of a refused start",
            client.get_offline_maintenance_operation(
                v1::GetOfflineMaintenanceOperationRequest {
                    request_id: fresh_request_id_bytes()?,
                    operation_id: operation_id.into_bytes().to_vec(),
                },
                &authenticated,
            ),
        )
        .await?;
        if !matches!(
            response.result,
            Some(v1::get_offline_maintenance_operation_response::Result::NotFound(_))
        ) {
            return Err(test_failure(
                "a start refused for no active contract wrote a receipt",
            ));
        }
    }
    let _ = bounded_rpc(
        "CreateOfflineBackup after the first contract",
        client.create_offline_backup(
            create_backup_request(fresh_request_id_bytes()?, create_id, &name),
            &authenticated,
        ),
    )
    .await?;
    let operation = poll_until_terminal(&mut client, create_id, &authenticated).await?;
    if operation.phase != v1::OfflineMaintenancePhase::Succeeded as i32 {
        return Err(test_failure(format!(
            "the create after the first contract did not succeed: phase {} failure {}",
            operation.phase, operation.failure
        )));
    }
    drop(client);
    process.shutdown_cleanly()?;
    Ok(())
}

/// Sends one `AdminService` call over a raw gRPC channel with the given
/// `authorization` value, or with none, which the typed client cannot
/// express.
async fn raw_admin_call<Req, Resp>(
    address: SocketAddr,
    path: &'static str,
    request: Req,
    authorization: Option<&str>,
) -> Result<Resp, ClientError>
where
    Req: Send + Sync + 'static,
    Resp: Send + Sync + 'static,
    tonic_prost::ProstCodec<Req, Resp>: tonic::codec::Codec<Encode = Req, Decode = Resp> + Default,
{
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .map_err(|_| ClientError::ConnectionFailure)?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT)
        .connect()
        .await
        .map_err(|_| ClientError::ConnectionFailure)?;
    let mut grpc = tonic::client::Grpc::new(channel);
    grpc.ready()
        .await
        .map_err(|_| ClientError::ConnectionFailure)?;
    let mut request = tonic::Request::new(request);
    if let Some(authorization) = authorization {
        let value = authorization
            .parse()
            .map_err(|_| ClientError::ConnectionFailure)?;
        request.metadata_mut().insert("authorization", value);
    }
    grpc.unary(
        request,
        tonic::codegen::http::uri::PathAndQuery::from_static(path),
        tonic_prost::ProstCodec::default(),
    )
    .await
    .map(tonic::Response::into_inner)
    .map_err(ClientError::from_status)
}

/// Asserts the ADR-0062 Amendment 1 refusal: `ContractMismatch` with no
/// active contract version (Amendment 2).
fn expect_no_active_contract(
    rpc: &str,
    answer: Result<Result<(), ClientError>, tokio::time::error::Elapsed>,
) -> TestResult<()> {
    match answer {
        Err(_) => Err(test_failure(format!("{rpc} without a contract timed out"))),
        Ok(Err(ClientError::Public(error)))
            if error.kind() == PublicErrorKind::ContractMismatch
                && error.details()
                    == &riffdb_errors::PublicErrorDetails::ContractMismatch {
                        active_contract_version: None,
                    } =>
        {
            Ok(())
        }
        Ok(other) => Err(test_failure(format!(
            "{rpc} without a contract was not the no-active-contract refusal: {other:?}"
        ))),
    }
}

/// Asserts the ADR-0062 Amendment 3 answer to an unauthenticated
/// maintenance request before the first contract: `UNAUTHENTICATED`, with no
/// contract detail.
fn expect_unauthenticated(
    rpc: &str,
    answer: Result<Result<(), ClientError>, tokio::time::error::Elapsed>,
) -> TestResult<()> {
    match answer {
        Err(_) => Err(test_failure(format!("{rpc} without a contract timed out"))),
        Ok(Err(ClientError::DetailsFree(DetailsFreeStatus::Unauthenticated))) => Ok(()),
        Ok(other) => Err(test_failure(format!(
            "{rpc} without a contract was not UNAUTHENTICATED: {other:?}"
        ))),
    }
}

struct ReadyFixture {
    process: ServerProcess,
    client: RiffDbClient,
    authenticated: CallMetadata,
    /// The listener the fixture became ready on.
    address: SocketAddr,
}

/// A ready primary with the bootstrap operator and the budget contract.
async fn ready_fixture(temporary: &TemporaryDirectory) -> TestResult<ReadyFixture> {
    ready_fixture_with(temporary, true).await
}

/// A ready primary with the bootstrap operator and, when `deploy`, the
/// budget contract.
async fn ready_fixture_with(
    temporary: &TemporaryDirectory,
    deploy: bool,
) -> TestResult<ReadyFixture> {
    let database_path = temporary.path().join("riffdb.redb");
    let backup_root = temporary.path().join("backups");
    let capability_keys_path = temporary.path().join("capability.keys");
    let idempotency_keys_path = temporary.path().join("idempotency.keys");
    let bootstrap_path = temporary.path().join("bootstrap.credential");

    write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
    let generated_bootstrap =
        generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    write_protected_file(
        &bootstrap_path,
        generated_bootstrap.render_document().expose_secret(),
    )?;
    drop(generated_bootstrap);
    let retained_bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
    let authenticated = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    let process = ServerProcess::spawn(
        &database_path,
        &backup_root,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let address = process.wait_for_ready_address(PROCESS_START_TIMEOUT)?;
    let mut client = connect(address).await?;
    assert_bootstrap_created(
        bounded_rpc(
            "ready fixture bootstrap",
            client.create_bootstrap_capability(
                bootstrap_request(&retained_bootstrap)?,
                &bootstrap_metadata(&retained_bootstrap)?,
            ),
        )
        .await?,
    )?;
    if !deploy {
        return Ok(ReadyFixture {
            process,
            client,
            authenticated,
            address,
        });
    }
    assert_contract_activated(
        bounded_rpc(
            "ready fixture deployment",
            client.deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id_bytes()?,
                    source: BUDGET_CONTRACT.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &authenticated,
            ),
        )
        .await?,
    )?;
    Ok(ReadyFixture {
        process,
        client,
        authenticated,
        address,
    })
}

/// Polls one receipt to any terminal phase, successful or failed.
async fn poll_until_terminal(
    client: &mut RiffDbClient,
    operation_id: OfflineMaintenanceOperationId,
    metadata: &CallMetadata,
) -> TestResult<v1::OfflineMaintenanceOperation> {
    timeout(MAINTENANCE_TIMEOUT, async {
        loop {
            let response = bounded_rpc(
                "GetOfflineMaintenanceOperation until terminal",
                client.get_offline_maintenance_operation(
                    v1::GetOfflineMaintenanceOperationRequest {
                        request_id: fresh_request_id_bytes()?,
                        operation_id: operation_id.into_bytes().to_vec(),
                    },
                    metadata,
                ),
            )
            .await?;
            let Some(v1::get_offline_maintenance_operation_response::Result::Found(operation)) =
                response.result
            else {
                return Err(test_failure("maintenance receipt was not found"));
            };
            if operation.phase == v1::OfflineMaintenancePhase::Succeeded as i32
                || operation.phase == v1::OfflineMaintenancePhase::FailedClosed as i32
            {
                return Ok(operation);
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| test_failure("maintenance operation did not reach a terminal phase"))?
}

fn assert_no_mcp_maintenance_surface() -> TestResult<()> {
    for forbidden in [
        "CreateOfflineBackup",
        "RestoreOfflineBackup",
        "GetOfflineMaintenanceOperation",
        "riffdb.backup",
        "backup.create",
        "backup.restore",
        "backup.operation",
    ] {
        if FIXED_MCP_REGISTRY.contains(forbidden) {
            return Err(test_failure(format!(
                "offline maintenance leaked into the fixed MCP registry as {forbidden}"
            )));
        }
    }
    Ok(())
}

async fn bounded_rpc<T, E>(
    label: &'static str,
    future: impl Future<Output = Result<T, E>>,
) -> TestResult<T>
where
    E: std::fmt::Display,
{
    match timeout(RPC_TIMEOUT, future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(test_failure(format!("{label} failed: {error}"))),
        Err(_) => Err(test_failure(format!("{label} exceeded its deadline"))),
    }
}

async fn connect(address: SocketAddr) -> TestResult<RiffDbClient> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT);
    bounded_rpc("gRPC connection", RiffDbClient::connect(endpoint)).await
}

async fn connect_eventually(address: SocketAddr) -> TestResult<RiffDbClient> {
    timeout(PROCESS_START_TIMEOUT, async move {
        loop {
            match connect(address).await {
                Ok(client) => return Ok(client),
                Err(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .map_err(|_| test_failure("recovery listener did not accept a connection"))?
}

async fn restore_eventually(
    client: &mut RiffDbClient,
    operation_id: OfflineMaintenanceOperationId,
    backup_name: &BackupNameV1,
    metadata: &CallMetadata,
) -> TestResult<v1::RestoreOfflineBackupResponse> {
    timeout(PROCESS_START_TIMEOUT, async {
        loop {
            let request =
                restore_backup_request(fresh_request_id_bytes()?, operation_id, backup_name);
            match client.restore_offline_backup(request, metadata).await {
                Ok(response) => return Ok(response),
                Err(_) => tokio::task::yield_now().await,
            }
        }
    })
    .await
    .map_err(|_| test_failure("recovery restore admission did not become available"))?
}

async fn require_staged_authentication_denial(
    client: &mut RiffDbClient,
    restore: &RestoreOfflineBackup,
    metadata: &CallMetadata,
) -> TestResult<()> {
    timeout(PROCESS_START_TIMEOUT, async {
        loop {
            let request_id = fresh_request_id_bytes()?;
            match client
                .restore_offline_backup(restore_operation_request(request_id, restore), metadata)
                .await
            {
                Err(ClientError::DetailsFree(DetailsFreeStatus::Unauthenticated)) => {
                    return Ok(());
                }
                Err(ClientError::Public(error))
                    if error.kind() == PublicErrorKind::AuthorizationDenied =>
                {
                    return Ok(());
                }
                Err(_) => tokio::task::yield_now().await,
                Ok(_) => {
                    return Err(test_failure(
                        "staged-only recovery accepted a bearer denied by the backup",
                    ));
                }
            }
        }
    })
    .await
    .map_err(|_| test_failure("denied staged authorization did not become observable"))?
}

async fn poll_terminal_operation(
    client: &mut RiffDbClient,
    operation_id: OfflineMaintenanceOperationId,
    metadata: &CallMetadata,
) -> TestResult<v1::OfflineMaintenanceOperation> {
    timeout(MAINTENANCE_TIMEOUT, async {
        loop {
            let response = bounded_rpc(
                "GetOfflineMaintenanceOperation after readiness",
                client.get_offline_maintenance_operation(
                    v1::GetOfflineMaintenanceOperationRequest {
                        request_id: fresh_request_id_bytes()?,
                        operation_id: operation_id.into_bytes().to_vec(),
                    },
                    metadata,
                ),
            )
            .await?;
            let Some(v1::get_offline_maintenance_operation_response::Result::Found(operation)) =
                response.result
            else {
                return Err(test_failure(
                    "terminal maintenance receipt was not available after readiness",
                ));
            };
            // Status reads report the receipt last published (ADR-0389), so an
            // online backup is also observed between its artifact publication
            // and its validation.
            if operation.phase == v1::OfflineMaintenancePhase::Draining as i32
                || operation.phase == v1::OfflineMaintenancePhase::Offline as i32
                || operation.phase == v1::OfflineMaintenancePhase::ArtifactPublished as i32
                || operation.phase == v1::OfflineMaintenancePhase::Validating as i32
            {
                tokio::task::yield_now().await;
                continue;
            }
            if operation.phase != v1::OfflineMaintenancePhase::Succeeded as i32
                || operation.failure != v1::OfflineMaintenanceFailureClass::Unspecified as i32
            {
                return Err(test_failure(format!(
                    "maintenance readiness was published before a successful terminal receipt \
                     (phase {}, failure {})",
                    operation.phase, operation.failure
                )));
            }
            return Ok(operation);
        }
    })
    .await
    .map_err(|_| {
        test_failure("maintenance operation did not reach terminal phase within timeout")
    })?
}

fn require_started_operation<'a>(
    disposition: i32,
    operation: Option<&'a v1::OfflineMaintenanceOperation>,
    expected_disposition: v1::OfflineMaintenanceStartDisposition,
    expected_id: OfflineMaintenanceOperationId,
    expected_kind: v1::OfflineMaintenanceOperationKind,
    expected_name: &BackupNameV1,
    expected_phase: v1::OfflineMaintenancePhase,
) -> TestResult<&'a v1::OfflineMaintenanceOperation> {
    let operation =
        operation.ok_or_else(|| test_failure("maintenance start omitted its operation"))?;
    if disposition != expected_disposition as i32
        || operation.operation_id != expected_id.into_bytes()
        || operation.kind != expected_kind as i32
        || operation.backup_name != expected_name.as_str()
        || operation.input_hash.len() != 32
        || operation.phase != expected_phase as i32
        || operation.failure != v1::OfflineMaintenanceFailureClass::Unspecified as i32
    {
        return Err(test_failure(format!(
            "maintenance start returned unexpected receipt fields: disposition={disposition}, kind={}, name={}, hash_len={}, phase={}, failure={}",
            operation.kind,
            operation.backup_name,
            operation.input_hash.len(),
            operation.phase,
            operation.failure,
        )));
    }
    Ok(operation)
}

fn assert_same_operation_identity(
    accepted: &v1::OfflineMaintenanceOperation,
    terminal: &v1::OfflineMaintenanceOperation,
) -> TestResult<()> {
    if accepted.operation_id != terminal.operation_id
        || accepted.kind != terminal.kind
        || accepted.backup_name != terminal.backup_name
        || accepted.input_hash != terminal.input_hash
    {
        return Err(test_failure(
            "maintenance receipt changed its immutable semantic identity",
        ));
    }
    Ok(())
}

async fn assert_authenticated_frontier(
    client: &mut RiffDbClient,
    metadata: &CallMetadata,
    expected_sequence: u64,
) -> TestResult<()> {
    let response = bounded_rpc(
        "authenticated Health frontier",
        client.health(
            v1::HealthRequest {
                request_id: Some(fresh_request_id_bytes()?),
            },
            metadata,
        ),
    )
    .await?;
    let Some(v1::health_response::Result::Authenticated(report)) = response.result else {
        return Err(test_failure(
            "the retained backed-up bearer did not reach authenticated Health",
        ));
    };
    if !matches!(
        v1::HealthStatus::try_from(report.status),
        Ok(v1::HealthStatus::Ready | v1::HealthStatus::Degraded)
    ) || report.active_contract_version != Some(CONTRACT_VERSION)
        || report.last_commit_sequence != Some(expected_sequence)
    {
        return Err(test_failure(format!(
            "authenticated Health did not report restored frontier {expected_sequence}"
        )));
    }
    Ok(())
}

fn create_backup_request(
    request_id: Vec<u8>,
    operation_id: OfflineMaintenanceOperationId,
    backup_name: &BackupNameV1,
) -> v1::CreateOfflineBackupRequest {
    v1::CreateOfflineBackupRequest {
        request_id,
        operation_id: operation_id.into_bytes().to_vec(),
        backup_name: backup_name.as_str().to_owned(),
    }
}

fn restore_backup_request(
    request_id: Vec<u8>,
    operation_id: OfflineMaintenanceOperationId,
    backup_name: &BackupNameV1,
) -> v1::RestoreOfflineBackupRequest {
    v1::RestoreOfflineBackupRequest {
        request_id,
        operation_id: operation_id.into_bytes().to_vec(),
        backup_name: backup_name.as_str().to_owned(),
        replacement_confirmation:
            v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget as i32,
    }
}

fn restore_operation_request(
    request_id: Vec<u8>,
    restore: &RestoreOfflineBackup,
) -> v1::RestoreOfflineBackupRequest {
    let replacement_confirmation = match restore.confirmation() {
        OfflineMaintenanceReplacementConfirmation::NotProvided => {
            v1::OfflineMaintenanceReplacementConfirmation::Unspecified
        }
        OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget => {
            v1::OfflineMaintenanceReplacementConfirmation::AllowReplaceNonemptyTarget
        }
    };
    v1::RestoreOfflineBackupRequest {
        request_id,
        operation_id: restore.operation_id().into_bytes().to_vec(),
        backup_name: restore.backup_name().as_str().to_owned(),
        replacement_confirmation: replacement_confirmation as i32,
    }
}

fn bootstrap_request(
    credential: &RetainedBootstrapCredential,
) -> TestResult<v1::CreateCapabilityRequest> {
    use v1::capability_permission::Permission;

    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: CONTRACT_LINEAGE.to_owned(),
        stable_id,
    };
    Ok(v1::CreateCapabilityRequest {
        request_id: fresh_request_id_bytes()?,
        mode: v1::CapabilityCreateMode::Bootstrap as i32,
        capability_id: credential.capability_id().into_bytes().to_vec(),
        principal_id: "wp155-maintainer".to_owned(),
        actor_kind: v1::ActorKind::Human as i32,
        requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS,
        audiences: vec![AUDIENCE.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            permissions: vec![
                v1::CapabilityPermission {
                    permission: Some(Permission::DeployContract(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::InvokeCommand(scoped(1))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::InvokeCommand(scoped(2))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadEntity(scoped(1))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadHealth(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::AdministerCapabilities(v1::Unit {})),
                },
            ],
            field_visibility: vec![v1::EntityFieldVisibility {
                contract_lineage: CONTRACT_LINEAGE.to_owned(),
                entity_type_id: 1,
                field_ids: vec![1, 3, 5],
                secret_field_ids: Vec::new(),
            }],
            max_scan_rows: 100,
            approval_required: Vec::new(),
            row_policy: None,
            export: None,
            reimport: None,
            vector_inspection: None,
        }),
        rotates_capability_id: None,
    })
}

fn bootstrap_metadata(
    credential: &RetainedBootstrapCredential,
) -> TestResult<BootstrapCallMetadata> {
    let credential = TransportBootstrapCredential::new(bootstrap_token_text(credential)?)?;
    Ok(BootstrapCallMetadata::new(credential))
}

fn bearer_credential(credential: &RetainedBootstrapCredential) -> TestResult<BearerCredential> {
    BearerCredential::new(bootstrap_token_text(credential)?).map_err(Into::into)
}

fn bootstrap_token_text(credential: &RetainedBootstrapCredential) -> TestResult<&str> {
    str::from_utf8(credential.token().expose_secret()).map_err(Into::into)
}

fn assert_bootstrap_created(response: v1::CreateCapabilityResponse) -> TestResult<()> {
    let Some(v1::create_capability_response::Result::Bootstrap(result)) = response.result else {
        return Err(test_failure(
            "bootstrap capability response used the wrong result family",
        ));
    };
    let Some(v1::bootstrap_create_capability_result::Result::Created(transition)) = result.result
    else {
        return Err(test_failure("bootstrap capability was not newly created"));
    };
    if transition.administration_sequence == 0 || transition.identity.is_none() {
        return Err(test_failure(
            "bootstrap capability transition was incomplete",
        ));
    }
    Ok(())
}

fn assert_contract_activated(response: v1::DeployContractResponse) -> TestResult<()> {
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = response.result else {
        return Err(test_failure("budget contract was not newly activated"));
    };
    if contract.contract_lineage != CONTRACT_LINEAGE
        || contract.contract_version != CONTRACT_VERSION
    {
        return Err(test_failure(
            "activated budget contract identity was unexpected",
        ));
    }
    Ok(())
}

fn entity_request(entity_key: &[u8]) -> TestResult<v1::GetEntityRequest> {
    Ok(v1::GetEntityRequest {
        request_id: fresh_request_id_bytes()?,
        contract: Some(v1::ContractSelection {
            selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
        }),
        entity_type_id: 1,
        entity_key: entity_key.to_vec(),
        fields: Some(v1::FieldSelection {
            field_ids: vec![1, 3, 5],
        }),
    })
}

fn found_entity(response: v1::GetEntityResponse) -> TestResult<v1::Entity> {
    match response.result {
        Some(v1::get_entity_response::Result::Found(entity)) => Ok(entity),
        _ => Err(test_failure("budget entity was not found")),
    }
}

fn found_outcome(response: v1::GetOutcomeResponse) -> TestResult<v1::ExecuteCommandResponse> {
    match response.result {
        Some(v1::get_outcome_response::Result::Found(outcome)) => Ok(outcome),
        _ => Err(test_failure("durable command outcome was not found")),
    }
}

fn amount(minor_units: i128) -> TestResult<Amount> {
    Amount::from_minor_units(minor_units)
        .ok_or_else(|| test_failure("budget test amount exceeded the generated type"))
}

fn one_attempt() -> AttemptBudget {
    AttemptBudget::new(1).expect("one is a nonzero submission bound")
}

fn retry_attempts() -> AttemptBudget {
    AttemptBudget::new(8).expect("eight is a nonzero submission bound")
}

fn reserve_loopback_address() -> io::Result<SocketAddr> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?;
    drop(listener);
    Ok(address)
}

fn budget_entity_key() -> TestResult<Vec<u8>> {
    let entity_type = EntityTypeId::new(1).expect("Budget has frozen nonzero entity ID 1");
    let mut key = EntityKeyBuilder::new(entity_type);
    key.push_uuid(&ORGANIZATION_ID)?;
    key.push_i64(FISCAL_YEAR)?;
    Ok(key.finish()?.into_bytes())
}

fn fresh_request_id_bytes() -> TestResult<Vec<u8>> {
    Ok(generate_request_id()?.into_bytes().to_vec())
}

fn probe_database_id_offline(path: &Path) -> TestResult<riffdb_types::DatabaseId> {
    let store = RedbStore::open(path)?;
    let probe = store.probe_database_identity()?;
    drop(store);
    match probe {
        DatabaseIdentityProbe::Existing(database_id) => Ok(database_id),
        DatabaseIdentityProbe::NeedsInitialization => Err(test_failure(
            "stopped RiffDB database omitted its permanent DatabaseId",
        )),
    }
}

fn write_protected_file(path: &Path, document: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(document)?;
    file.sync_all()?;
    drop(file);
    File::open(
        path.parent()
            .ok_or_else(|| io::Error::other("secret path has no parent"))?,
    )?
    .sync_all()
}

fn test_failure(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(io::Error::other(message.into()))
}

/// Whole-directory scope backed by the canonical testkit guard: removed on
/// `Drop` — pass, fail, or panic — with a dead-pid sweep for directories
/// orphaned by a killed harness. `RIFFDB_KEEP_WP155_TEST_DIRECTORY` still
/// retains the directory for evidence flows.
struct TemporaryDirectory {
    scratch: riffdb_testkit::scratch::ScratchDir,
}

impl TemporaryDirectory {
    fn new() -> io::Result<Self> {
        riffdb_testkit::scratch::ScratchDir::new("wp155-maintenance")
            .map(|scratch| Self { scratch })
    }

    fn path(&self) -> &Path {
        self.scratch.path()
    }
}

impl Drop for TemporaryDirectory {
    fn drop(&mut self) {
        if std::env::var_os("RIFFDB_KEEP_WP155_TEST_DIRECTORY").is_some() {
            // Disarm the inner guard so the evidence directory survives.
            self.scratch.keep();
        }
    }
}

enum ReaperCommand {
    Kill,
}

struct ServerProcess {
    stdin: Option<ChildStdin>,
    ready: Receiver<io::Result<String>>,
    reaper_commands: SyncSender<ReaperCommand>,
    exited: Receiver<io::Result<ExitStatus>>,
    reaper: Option<JoinHandle<()>>,
    stdout: Option<JoinHandle<usize>>,
    stderr: Option<JoinHandle<usize>>,
    exit_observed: bool,
}

impl ServerProcess {
    fn spawn(
        database_path: &Path,
        backup_root: &Path,
        capability_keys_path: &Path,
        idempotency_keys_path: &Path,
    ) -> io::Result<Self> {
        Self::spawn_at(
            database_path,
            backup_root,
            capability_keys_path,
            idempotency_keys_path,
            "127.0.0.1:0".parse().expect("valid loopback address"),
        )
    }

    fn spawn_at(
        database_path: &Path,
        backup_root: &Path,
        capability_keys_path: &Path,
        idempotency_keys_path: &Path,
        listen_address: SocketAddr,
    ) -> io::Result<Self> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
        command
            .arg("--database")
            .arg(database_path)
            .arg("--listen")
            .arg(listen_address.to_string())
            .arg("--environment")
            .arg(ENVIRONMENT)
            .arg("--audience")
            .arg(AUDIENCE)
            .arg("--backup-root")
            .arg(backup_root)
            .arg("--projections-root")
            .arg(database_path.with_extension("projections"))
            .arg("--capability-keys")
            .arg(capability_keys_path)
            .arg("--idempotency-keys")
            .arg(idempotency_keys_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command.spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("riffdbd stdin missing"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("riffdbd stdout missing"))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("riffdbd stderr missing"))?;

        let (ready_sender, ready) = mpsc::channel();
        let stdout = thread::spawn(move || read_readiness_stream(stdout, ready_sender));
        let stderr = thread::spawn(move || drain_stream(stderr));
        let (reaper_commands, commands) = mpsc::sync_channel(1);
        let (exit_sender, exited) = mpsc::sync_channel(1);
        let reaper = thread::spawn(move || reap_child(child, commands, exit_sender));

        Ok(Self {
            stdin: Some(stdin),
            ready,
            reaper_commands,
            exited,
            reaper: Some(reaper),
            stdout: Some(stdout),
            stderr: Some(stderr),
            exit_observed: false,
        })
    }

    fn wait_for_ready_address(&self, deadline: Duration) -> TestResult<SocketAddr> {
        let line = match self.ready.recv_timeout(deadline) {
            Ok(result) => result?,
            Err(RecvTimeoutError::Timeout) => {
                return Err(test_failure("riffdbd readiness line timed out"));
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(test_failure(
                    "riffdbd exited before publishing the expected readiness line",
                ));
            }
        };
        let address = line
            .strip_prefix(READY_PREFIX)
            .ok_or_else(|| test_failure("riffdbd emitted an unknown readiness line"))?
            .parse::<SocketAddr>()?;
        if !address.ip().is_loopback() || address.port() == 0 {
            return Err(test_failure(
                "riffdbd readiness address was not bound loopback",
            ));
        }
        Ok(address)
    }

    fn shutdown_cleanly(&mut self) -> TestResult<()> {
        let mut stdin = self
            .stdin
            .take()
            .ok_or_else(|| test_failure("riffdbd stdin was already closed"))?;
        stdin.write_all(SHUTDOWN_COMMAND)?;
        stdin.flush()?;
        drop(stdin);
        self.wait_for_successful_exit(PROCESS_STOP_TIMEOUT)
    }

    fn wait_for_successful_exit(&mut self, deadline: Duration) -> TestResult<()> {
        match self.exited.recv_timeout(deadline) {
            Ok(result) => {
                self.exit_observed = true;
                let (stdout_bytes, stderr_bytes) = self.join_threads()?;
                let status = result?;
                if !status.success() {
                    return Err(test_failure(format!(
                        "riffdbd exited with {status}; drained {stdout_bytes} stdout and {stderr_bytes} stderr bytes"
                    )));
                }
                Ok(())
            }
            Err(RecvTimeoutError::Timeout) => {
                let _ = self.reaper_commands.send(ReaperCommand::Kill);
                if self.exited.recv_timeout(PROCESS_KILL_TIMEOUT).is_ok() {
                    self.exit_observed = true;
                    let _ = self.join_threads();
                }
                Err(test_failure("riffdbd clean shutdown timed out"))
            }
            Err(RecvTimeoutError::Disconnected) => {
                Err(test_failure("riffdbd process reaper disconnected"))
            }
        }
    }

    fn join_threads(&mut self) -> TestResult<(usize, usize)> {
        if let Some(reaper) = self.reaper.take() {
            reaper
                .join()
                .map_err(|_| test_failure("riffdbd process reaper panicked"))?;
        }
        let stdout_bytes = self
            .stdout
            .take()
            .ok_or_else(|| test_failure("riffdbd stdout reader was already joined"))?
            .join()
            .map_err(|_| test_failure("riffdbd stdout reader panicked"))?;
        let stderr_bytes = self
            .stderr
            .take()
            .ok_or_else(|| test_failure("riffdbd stderr reader was already joined"))?
            .join()
            .map_err(|_| test_failure("riffdbd stderr reader panicked"))?;
        Ok((stdout_bytes, stderr_bytes))
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        self.stdin.take();
        if !self.exit_observed {
            let _ = self.reaper_commands.send(ReaperCommand::Kill);
            if self.exited.recv_timeout(PROCESS_KILL_TIMEOUT).is_ok() {
                self.exit_observed = true;
                let _ = self.join_threads();
            }
        }
    }
}

fn reap_child(
    mut child: Child,
    commands: Receiver<ReaperCommand>,
    exited: SyncSender<io::Result<ExitStatus>>,
) {
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let _ = exited.send(Ok(status));
                return;
            }
            Ok(None) => {}
            Err(error) => {
                let _ = exited.send(Err(error));
                return;
            }
        }
        match commands.recv_timeout(PROCESS_REAPER_POLL) {
            Ok(ReaperCommand::Kill) | Err(RecvTimeoutError::Disconnected) => {
                let _ = child.kill();
                let _ = exited.send(child.wait());
                return;
            }
            Err(RecvTimeoutError::Timeout) => {}
        }
    }
}

fn read_readiness_stream(stdout: ChildStdout, ready: Sender<io::Result<String>>) -> usize {
    read_readiness_lines(stdout, ready)
}

fn read_readiness_lines(mut reader: impl Read, ready: Sender<io::Result<String>>) -> usize {
    let mut reader = BufReader::new(&mut reader);
    let mut total = 0_usize;
    loop {
        match read_optional_bounded_line(&mut reader, MAX_CHILD_COMPONENT_BYTES) {
            Ok(Some(line)) => {
                total = total.saturating_add(line.len().saturating_add(1));
                if SHUTDOWN_EVIDENCE_PREFIXES
                    .iter()
                    .any(|prefix| line.starts_with(prefix))
                {
                    continue;
                }
                if !line.starts_with(READY_PREFIX) {
                    let _ = ready.send(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "riffdbd emitted an unknown readiness line",
                    )));
                    return total.saturating_add(drain_reader(&mut reader));
                }
                if ready.send(Ok(line)).is_err() {
                    return total.saturating_add(drain_reader(&mut reader));
                }
            }
            Ok(None) => return total,
            Err(error) => {
                let _ = ready.send(Err(error));
                return total.saturating_add(drain_reader(&mut reader));
            }
        }
    }
}

#[test]
fn readiness_reader_skips_only_bounded_exact_shutdown_evidence() -> TestResult<()> {
    let long_evidence = format!(
        "riffdb-writer-evidence-v1\t{}\nriffdbd-ready-v1\t127.0.0.1:12345\n",
        "0".repeat(900)
    );
    let (sender, receiver) = mpsc::channel();
    let consumed = read_readiness_lines(long_evidence.as_bytes(), sender);
    let ready = receiver.recv()??;
    if consumed != long_evidence.len() || ready != "riffdbd-ready-v1\t127.0.0.1:12345" {
        return Err(test_failure(
            "readiness reader did not skip exact bounded shutdown evidence",
        ));
    }

    let (sender, receiver) = mpsc::channel();
    let _ = read_readiness_lines(b"unregistered-evidence-v1\t0\n".as_slice(), sender);
    let error = receiver
        .recv()?
        .expect_err("unknown stdout must fail closed");
    if error.kind() != io::ErrorKind::InvalidData {
        return Err(test_failure(
            "unknown readiness output did not retain its closed error class",
        ));
    }
    Ok(())
}

fn read_optional_bounded_line(
    reader: &mut impl Read,
    maximum: usize,
) -> io::Result<Option<String>> {
    let mut bytes = Vec::with_capacity(maximum.min(64));
    let mut byte = [0_u8; 1];
    loop {
        match reader.read(&mut byte)? {
            0 if bytes.is_empty() => return Ok(None),
            0 => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "partial readiness line",
                ));
            }
            1 if byte[0] == b'\n' => break,
            1 if bytes.len() < maximum => bytes.push(byte[0]),
            1 => {
                drain_through_newline(reader)?;
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "readiness line exceeded its bound",
                ));
            }
            _ => unreachable!("one-byte read returned more than one byte"),
        }
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "readiness line was not UTF-8"))
}

fn drain_through_newline(reader: &mut impl Read) -> io::Result<()> {
    let mut byte = [0_u8; 1];
    loop {
        match reader.read(&mut byte)? {
            0 => return Ok(()),
            1 if byte[0] == b'\n' => return Ok(()),
            1 => {}
            _ => unreachable!("one-byte read returned more than one byte"),
        }
    }
}

fn drain_stream(stderr: ChildStderr) -> usize {
    drain_reader(&mut BufReader::new(stderr))
}

fn drain_reader(reader: &mut impl Read) -> usize {
    let mut total = 0_usize;
    let mut buffer = [0_u8; 1_024];
    loop {
        match reader.read(&mut buffer) {
            Ok(0) | Err(_) => return total,
            Ok(read) => total = total.saturating_add(read),
        }
    }
}
