#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-process WP-130 restart acceptance for the public Rust SDK and gRPC path.

use std::error::Error;
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::num::NonZeroU16;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::str;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use riffdb_auth::bootstrap_secret::{
    BootstrapCredential as RetainedBootstrapCredential, SystemEntropy,
    generate_bootstrap_credential, load_bootstrap_credential_file,
};
use riffdb_catalog::{ValidatedContractBundle, ValidatedReactiveModule, validate_catalog_history};
use riffdb_client_rust::generated::GeneratedCommand;
use riffdb_client_rust::generated::legal_spend::{
    AllocateBudget, AllocateBudgetOutcome, Amount, CONTRACT_LINEAGE, CONTRACT_VERSION,
    CreateBudget, CreateBudgetOutcome,
};
use riffdb_client_rust::{
    AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, ClientError, RiffDbClient,
    generate_capability_id, generate_request_id,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_errors::PublicErrorKind;
use riffdb_proto::app::v1 as app_v1;
use riffdb_proto::decimal_from_proto;
use riffdb_proto::v1;
use riffdb_storage_api::{
    AdministrationAuditReader, AdministrationAuditScan, AdministrationAuditScanRequest,
    EvidencePageLimit, OutboxClaimV1, OutboxDestinationIdV1, OutboxPageLimit, OutboxRepository,
    OutboxSucceedV1, OutboxTransitionResultV1, PendingOutboxScanV1,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    StartupValidationInputs, StorageScanLimit, StoredAdministrationAuditRecordV1,
    StructuralEvidenceCursor, StructuralEvidenceOpen, StructuralEvidencePage,
    StructuralEvidenceSession,
};
use riffdb_storage_redb::{
    RedbDormantPorts, RedbOfflineRetention, RedbOperationalPorts, RedbStore,
    downgrade_all_index_rows_to_v1_fixture, read_validated_prefix_checkpoint_bytes_fixture,
};
use riffdb_types::{
    AdministrationSequence, AggregateTypeId, DecimalSpec, DigestKeyId, EntityKeyBuilder,
    EntityTypeId, PartitionKeyBuilder, ReactiveModuleHash, ServiceAuditLinkV1, ServiceAuditPhaseV1,
    ServiceOperationV1, Timestamp,
};
use tokio::time::timeout;
use tonic::transport::Endpoint;

const AUDIENCE: &str = "riffdb-grpc-loopback";
const ENVIRONMENT: &str = "p1-restart-test";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const STARTUP_CENSUS_PREFIX: &str = "riffdb-startup-stages-v1\t";
const SHUTDOWN_COMMAND: &[u8] = b"shutdown\n";
const MAX_READY_LINE_BYTES: usize = 256;
/// Bound on retained child stderr lines (diagnostics only, never payload).
const MAX_RETAINED_STDERR_LINES: usize = 256;
/// Storage evidence lines a test may receive from one child.
const MAX_STORAGE_EVIDENCE_LINES: usize = 1_024;
/// Every storage evidence family (`ADR-0407` decision 2). Each also matches
/// the JSON record that carries the line as its evidence.
const STORAGE_EVIDENCE_FAMILIES: [&str; 7] = [
    "riffdb-bootstrap-custody-work-",
    "riffdb-retention-source-bytes-",
    "riffdb-backend-read-probe-",
    "riffdb-retention-extent-retired-",
    "riffdb-retention-physical-bytes-",
    "riffdb-retention-logical-bytes-",
    "riffdb-storage-evidence-dropped-",
];
const PROCESS_START_TIMEOUT: Duration = Duration::from_secs(15);
const PROCESS_STOP_TIMEOUT: Duration = Duration::from_secs(10);
const PROCESS_KILL_TIMEOUT: Duration = Duration::from_secs(5);
const PROCESS_REAPER_POLL: Duration = Duration::from_millis(10);
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_LIFETIME_SECONDS: u32 = 3_600;
const FISCAL_YEAR: i64 = 2027;
const ORGANIZATION_ID: [u8; 16] = [0x11; 16];
const MATTER_ID: [u8; 16] = [0x22; 16];
const APPROVED_MINOR_UNITS: i128 = 10_000;
const ALLOCATED_MINOR_UNITS: i128 = 2_500;

const CAPABILITY_KEY_DOCUMENT: &[u8] = b"riffdb-capability-digest-keys-v1\n7:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEY_DOCUMENT: &[u8] = b"riffdb-idempotency-digest-keys-v1\n9:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
const BUDGET_CONTRACT: &str = include_str!("../../contracts/examples/budget.riff");
const INDEXED_BUDGET_CONTRACT: &str = include_str!("fixtures/budget_indexed.riff");
const STREAMABLE_BUDGET_CONTRACT: &str = include_str!("fixtures/budget_streamable.riff");
const BUDGET_STREAM_MODULE: &str = include_str!("fixtures/budget_allocations.riffr");
const BUDGET_STREAM_OPERATION: &str = "BudgetAllocations";
const PRUNED_CONSUMER_NAME: &str = "pruned-history-consumer";
/// Daemon key IDs from the fixed key documents above (`7:` and `9:`).
const CAPABILITY_DIGEST_KEY_ID: u32 = 7;
const IDEMPOTENCY_DIGEST_KEY_ID: u32 = 9;

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

#[path = "p1_riffdbd_restart/bulk_decision_init_or_mutate.rs"]
mod bulk_decision_init_or_mutate;
#[path = "p1_riffdbd_restart/cross_tenant_watermark_isolation.rs"]
mod cross_tenant_watermark_isolation;
#[path = "p1_riffdbd_restart/missing_optional_field.rs"]
mod missing_optional_field;
#[path = "p1_riffdbd_restart/patch_command_inputs.rs"]
mod patch_command_inputs;
#[path = "p1_riffdbd_restart/primary_key_range_scans.rs"]
mod primary_key_range_scans;
#[path = "p1_riffdbd_restart/streaming_covered_aggregates.rs"]
mod streaming_covered_aggregates;
#[path = "p1_riffdbd_restart/unbound_event_reads.rs"]
mod unbound_event_reads;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: REP-002, REP-003, REC-001
async fn real_riffdbd_restart_preserves_budget_and_bootstrap_replay() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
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

    let bearer = bearer_credential(&retained_bootstrap)?;
    let authenticated = CallMetadata::authenticated(bearer);
    let entity_key = budget_entity_key()?;
    let create = CreateBudget {
        idempotency_key: "p1-create-budget".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };
    let allocate = AllocateBudget {
        idempotency_key: "p1-allocate-budget".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        matter_id: MATTER_ID,
        amount: amount(ALLOCATED_MINOR_UNITS)?,
    };

    // Establish the exact retained startup checkpoint while no process owns
    // the database. The production daemon is the writer in both runs; the
    // probe never races redb's exclusive database ownership.
    let mut checkpoint_seed_process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let _checkpoint_seed_address = checkpoint_seed_process.wait_for_ready_address()?;
    checkpoint_seed_process.shutdown_cleanly()?;
    let checkpoint_before_commands = read_validated_prefix_checkpoint_bytes_fixture(&database_path)
        .map_err(|error| test_failure(format!("checkpoint probe failed: {error:?}")))?;

    let mut first_process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let first_address = first_process.wait_for_ready_address()?;
    let mut first_client = connect(first_address).await?;

    let pre_bootstrap_health = bounded_rpc(
        "pre-bootstrap Health",
        first_client.health(
            v1::HealthRequest { request_id: None },
            &CallMetadata::default(),
        ),
    )
    .await?;
    assert_process_liveness(&pre_bootstrap_health)?;

    let bootstrap_created = bounded_rpc(
        "bootstrap capability creation",
        first_client.create_bootstrap_capability(
            bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await?;
    let bootstrap_transition = created_bootstrap_transition(bootstrap_created)?;

    // Retained bootstrap replay succeeds while the server is still in
    // `DeploymentRequired` before contract activation.
    let bootstrap_replayed = bounded_rpc(
        "retained bootstrap replay before activation",
        first_client.create_bootstrap_capability(
            bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await?;
    let replayed_transition = replayed_bootstrap_transition(bootstrap_replayed)?;
    assert_eq!(replayed_transition, bootstrap_transition);

    assert_principal_less_liveness(&mut first_client).await?;

    let deployment_health = bounded_rpc(
        "deployment-required Health",
        first_client.health(authenticated_health_request()?, &authenticated),
    )
    .await?;
    assert_authenticated_health(&deployment_health, v1::HealthStatus::NotReady, None, None)?;

    let deployment = bounded_rpc(
        "budget contract deployment",
        first_client.deploy_contract(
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
    assert_activated_budget_contract(deployment)?;

    let ready_health = bounded_rpc(
        "ready Health",
        first_client.health(authenticated_health_request()?, &authenticated),
    )
    .await?;
    assert_authoritatively_ready_health(&ready_health, Some(CONTRACT_VERSION), None)?;

    let created = bounded_rpc(
        "CreateBudget",
        first_client.execute_generated(&create, one_attempt(), &authenticated),
    )
    .await?;
    assert_eq!(
        created.response().status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    assert_eq!(created.response().commit_sequence, 1);
    assert_eq!(created.response().durability_mode, "group");
    let CreateBudgetOutcome::BudgetCreated { budget } = created.outcome() else {
        return Err(test_failure("CreateBudget did not return BudgetCreated"));
    };
    assert_eq!(budget.organization_id, ORGANIZATION_ID);
    assert_eq!(budget.fiscal_year, FISCAL_YEAR);
    assert_eq!(budget.approved_amount.minor_units(), APPROVED_MINOR_UNITS);
    assert_eq!(budget.allocated_amount.minor_units(), 0);

    let entity_after_create = found_entity(
        bounded_rpc(
            "entity read after CreateBudget",
            first_client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    assert_budget_entity(&entity_after_create, &entity_key, 1, 0)?;

    let allocated = bounded_rpc(
        "AllocateBudget",
        first_client.execute_generated(&allocate, one_attempt(), &authenticated),
    )
    .await?;
    assert_eq!(
        allocated.response().status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    assert_eq!(allocated.response().commit_sequence, 2);
    assert_eq!(allocated.response().durability_mode, "group");
    assert_schema_bound_allocated_outcome(allocated.response())?;
    let AllocateBudgetOutcome::Allocated { budget, remaining } = allocated.outcome() else {
        return Err(test_failure("AllocateBudget did not return Allocated"));
    };
    assert_eq!(budget.allocated_amount.minor_units(), ALLOCATED_MINOR_UNITS);
    assert_eq!(
        remaining.minor_units(),
        APPROVED_MINOR_UNITS - ALLOCATED_MINOR_UNITS
    );

    let entity_after_allocate = found_entity(
        bounded_rpc(
            "entity read after AllocateBudget",
            first_client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    assert_budget_entity(
        &entity_after_allocate,
        &entity_key,
        2,
        ALLOCATED_MINOR_UNITS,
    )?;
    assert_ne!(entity_after_create, entity_after_allocate);

    let outcome_before_restart = found_outcome(
        bounded_rpc(
            "outcome resolution before restart",
            first_client.get_outcome(
                allocate.outcome_request(generate_request_id()?)?,
                &authenticated,
            ),
        )
        .await?,
    )?;
    assert_eq!(
        outcome_before_restart.status,
        v1::execute_command_response::CompletionStatus::Replayed as i32
    );
    assert_schema_bound_allocated_outcome(&outcome_before_restart)?;
    assert_eq!(
        allocate.decode_outcome(&outcome_before_restart)?,
        AllocateBudgetOutcome::Allocated {
            budget: *budget,
            remaining: *remaining,
        }
    );

    drop(first_client);
    first_process.shutdown_cleanly()?;

    // A bounded V2 startup (ADR-0260) keeps the pre-command checkpoint; ADR-0188
    // forbids refreshing it at shutdown to cover the commands.
    assert_graceful_shutdown_preserves_pre_command_checkpoint(
        &database_path,
        checkpoint_before_commands.as_deref(),
    )?;

    let mut second_process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let second_address = second_process.wait_for_ready_address()?;
    // Accepted WP-748 qualification: a V2 source declines CLEAN; per ADR-0260
    // it then takes the ADR-0182 bounded dirty path. Pin that census: the
    // closed mode complete_validation, no rebuild, and no population walk.
    assert_readiness_path_rebuild_census(&second_process, "none")?;
    let mut second_client = connect(second_address).await?;

    assert_principal_less_liveness(&mut second_client).await?;

    let reopened_health = bounded_rpc(
        "Health after restart",
        second_client.health(authenticated_health_request()?, &authenticated),
    )
    .await?;
    assert_authenticated_health(
        &reopened_health,
        v1::HealthStatus::Degraded,
        Some(CONTRACT_VERSION),
        Some(2),
    )?;

    let entity_after_restart = found_entity(
        bounded_rpc(
            "entity read after restart",
            second_client.get_entity(entity_request(&entity_key)?, &authenticated),
        )
        .await?,
    )?;
    assert_eq!(entity_after_restart, entity_after_allocate);

    let outcome_after_restart = found_outcome(
        bounded_rpc(
            "outcome resolution after restart",
            second_client.get_outcome(
                allocate.outcome_request(generate_request_id()?)?,
                &authenticated,
            ),
        )
        .await?,
    )?;
    assert_eq!(outcome_after_restart, outcome_before_restart);

    // Per ADR-0370 (F-115), once the database is `Ready`, loopback bootstrap
    // calls are rejected immediately without suspending or stopping the route.
    let ready_bootstrap_error = tokio::time::timeout(
        Duration::from_secs(10),
        second_client.create_bootstrap_capability(
            bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await
    .map_err(|_| test_failure("timed out waiting for Ready bootstrap refusal".to_owned()))?
    .expect_err("Ready route must refuse bootstrap without mutating route state");
    assert!(
        matches!(
            ready_bootstrap_error,
            ClientError::Public(ref public) if public.kind() == PublicErrorKind::StorageUnavailable
        ),
        "Ready route must refuse bootstrap with StorageUnavailable, got {ready_bootstrap_error:?}"
    );
    let mut live_subscription = bounded_rpc(
        "live commit subscription before clean shutdown",
        second_client.subscribe_commits(
            v1::SubscribeCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                after_sequence: Some(1),
                maximum_lifetime_nanos: 300_000_000_000,

                observed_history_incarnation: None,
            },
            &authenticated,
        ),
    )
    .await?;
    let retained = bounded_rpc(
        "commit subscription catches up without any new writes",
        live_subscription.message(),
    )
    .await?
    .ok_or_else(|| test_failure("commit subscription closed before catch-up".to_owned()))?;
    assert!(matches!(
        retained.notification,
        Some(v1::commit_notification::Notification::Commit(commit)) if commit.commit_sequence == 2
    ));
    second_process.shutdown_cleanly()?;
    drop(live_subscription);
    drop(second_client);
    rebuild_bootstrap_from_stopped_budget_daemon(&database_path).await?;
    Ok(())
}

/// Before 1.0 no open migrates an index row (`ADR-0399` decision 1): a store
/// holding a V1 secondary-index row never reaches readiness, the daemon exits
/// with the typed `RDB-FORMAT-0101` refusal, and every later start refuses
/// the same way.
// req: STO-022
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_riffdbd_refuses_a_v1_index_row_before_public_readiness() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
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
    let root_metadata = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    let entity_key = budget_entity_key()?;
    let create = CreateBudget {
        idempotency_key: "p1-create-indexed-budget".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };

    let mut first_process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let first_address = first_process.wait_for_ready_address()?;
    let mut first_client = connect(first_address).await?;

    let bootstrap_created = bounded_rpc(
        "indexed fixture bootstrap",
        first_client.create_bootstrap_capability(
            bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await?;
    let _ = created_bootstrap_transition(bootstrap_created)?;

    let deployment = bounded_rpc(
        "indexed budget contract deployment",
        first_client.deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: INDEXED_BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &root_metadata,
        ),
    )
    .await?;
    assert_activated_budget_contract(deployment)?;

    let created = bounded_rpc(
        "indexed CreateBudget",
        first_client.execute_with_retry(
            &create.idempotent_command()?,
            one_attempt(),
            &root_metadata,
        ),
    )
    .await?;
    assert_eq!(
        created.status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    assert_eq!(created.commit_sequence, 1);
    assert_eq!(created.contract_version, CONTRACT_VERSION);
    assert_eq!(created.durability_mode, "group");

    let restricted_token = normal_capability_token(
        bounded_rpc(
            "explicit partition capability creation",
            first_client
                .create_capability(explicit_partition_capability_request()?, &root_metadata),
        )
        .await?,
    )?;
    let restricted_metadata =
        CallMetadata::authenticated(BearerCredential::new(&restricted_token)?);

    let before_migration = found_entity(
        bounded_rpc(
            "indexed entity read before migration",
            first_client.get_entity(entity_request(&entity_key)?, &restricted_metadata),
        )
        .await?,
    )?;
    assert_budget_entity(&before_migration, &entity_key, 1, 0)?;

    drop(first_client);
    first_process.shutdown_cleanly()?;

    assert_eq!(
        downgrade_all_index_rows_to_v1_fixture(&database_path)?,
        1,
        "the stopped indexed workload must contain exactly one canonical V2 row"
    );

    // The refusal repeats on every start: no open migrates or repairs the row.
    // The storage boundary proves the index bytes themselves are unchanged
    // (storage_recovery_matrix a_v1_index_row_is_refused_on_every_open_without_mutation).
    for attempt in ["first", "second"] {
        let mut refused_process = ServerProcess::spawn(
            &database_path,
            &capability_keys_path,
            &idempotency_keys_path,
        )?;
        let status = refused_process.wait_for_exit(PROCESS_START_TIMEOUT)?;
        assert!(
            !status.success(),
            "riffdbd served a store holding a V1 index row on the {attempt} start"
        );
        assert!(
            refused_process.wait_for_ready_address().is_err(),
            "riffdbd reported readiness before refusing on the {attempt} start"
        );
        let lines = refused_process.stderr_lines();
        let failure = lines
            .iter()
            .find(|line| line.contains("RDB-LOG-0004"))
            .unwrap_or_else(|| panic!("no failure event: {lines:?}"));
        assert!(
            failure.contains(
                "RDB-FORMAT-0101: unsupported_format: the store holds a secondary-index row encoding this release does not read; reason=earlier_row_encoding binary=alpha-"
            )
                && failure.contains("action=create_new_database")
                && failure.contains("the logical content and format markers are unchanged"),
            "the V1 index refusal is not the typed unsupported-format refusal: {failure}"
        );
        // The cause is the row encoding, not the origin, and the open committed
        // its own lifecycle pages first, so the text claims neither
        // (`ADR-0399` decision 3).
        assert!(
            !failure.contains("origin=not_fresh_v3")
                && !failure.contains("written by another release")
                && !failure.contains("no row and no marker was changed"),
            "the V1 index refusal misstates its cause or what changed: {failure}"
        );
        assert!(
            !failure.contains(temporary.path().to_string_lossy().as_ref()),
            "the refusal names the data directory: {failure}"
        );
    }
    Ok(())
}

/// A legacy durability journal is another release's format (`ADR-0407`
/// decision 4, `ADR-0399` decision 3): empty or not, the daemon never
/// migrates it, exits before readiness with the typed `RDB-FORMAT-0101`
/// refusal naming the binary identity and `create_new_database`, and prints
/// no path. Every later start refuses the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_riffdbd_refuses_a_legacy_journal_empty_or_not_without_a_path() -> TestResult<()> {
    for nonempty in [false, true] {
        let temporary = TemporaryDirectory::new()?;
        let database_path = temporary.path().join("riffdb.redb");
        let capability_keys_path = temporary.path().join("capability.keys");
        let idempotency_keys_path = temporary.path().join("idempotency.keys");
        write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
        write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;

        let mut first_process = ServerProcess::spawn(
            &database_path,
            &capability_keys_path,
            &idempotency_keys_path,
        )?;
        first_process.wait_for_ready_address()?;
        first_process.shutdown_cleanly()?;
        riffdb_storage_redb::replace_with_legacy_journal_fixture(&database_path, nonempty)?;
        let journal = riffdb_storage_redb::legacy_journal_fixture_bytes(&database_path)?;

        for attempt in ["first", "second"] {
            let mut refused_process = ServerProcess::spawn(
                &database_path,
                &capability_keys_path,
                &idempotency_keys_path,
            )?;
            let status = refused_process.wait_for_exit(PROCESS_START_TIMEOUT)?;
            assert!(
                !status.success(),
                "riffdbd served a store with a legacy journal (nonempty={nonempty}) on the {attempt} start"
            );
            assert!(
                refused_process.wait_for_ready_address().is_err(),
                "riffdbd reported readiness before refusing on the {attempt} start"
            );
            let lines = refused_process.stderr_lines();
            let failure = lines
                .iter()
                .find(|line| line.contains("RDB-LOG-0004"))
                .unwrap_or_else(|| panic!("no failure event: {lines:?}"));
            assert!(
                failure.contains("RDB-FORMAT-0101: ")
                    && failure.contains("unsupported_format")
                    && failure.contains("reason=earlier_journal_encoding")
                    && failure.contains("binary=alpha-")
                    && failure.contains("action=create_new_database"),
                "the legacy journal refusal is not the typed unsupported-format refusal: {failure}"
            );
            let directory = temporary.path().to_string_lossy();
            assert!(
                lines.iter().all(
                    |line| !line.contains(directory.as_ref()) && !line.contains(".riffjournal")
                ),
                "the refusal names a path: {lines:?}"
            );
            // Nothing migrated, rewrote or deleted the journal.
            assert_eq!(
                riffdb_storage_redb::legacy_journal_fixture_bytes(&database_path)?,
                journal,
                "the {attempt} refused start changed the legacy journal"
            );
        }
    }
    Ok(())
}

const V1_SAGA_FRAME_PATH: &str = "RIFFDB_P1_V1_SAGA_FRAME_PATH";

/// One saga in this store's identity, admitted with no ledger so its V1 and
/// V2 encodings carry the same facts.
fn v1_fixture_saga(database_id: riffdb_types::DatabaseId) -> riffdb_types::StoredSagaInstanceV2 {
    use riffdb_types::{
        ActorId, ActorKind, Audience, CapabilityId, ContractBundleHash, ContractLineage,
        ContractVersion, Environment, IdempotencyKey, PlanHash, SagaFencingToken, SagaId,
        SagaLifecycleStatusV1, SagaRetainedAuthorityV1, SagaRevision, StoredSagaInstanceV2,
        TenantScope, format_saga_delegated_actor_id,
    };
    fn uuid_bytes(fill: u8) -> [u8; 16] {
        let mut bytes = [fill; 16];
        bytes[6] = 0x70 | (fill & 0x0f);
        bytes[8] = 0x80 | (fill & 0x3f);
        bytes
    }
    let lineage = ContractLineage::new("OrderDesk").expect("lineage");
    let now = Timestamp::new(1_700_000_000, 0).expect("timestamp");
    let authority = SagaRetainedAuthorityV1::new(
        CapabilityId::from_bytes(uuid_bytes(0x21)).expect("capability id"),
        std::num::NonZeroU64::MIN,
        ActorId::new("customer").expect("actor"),
        ActorKind::Human,
        Audience::new("riffdb:OrderDesk").expect("audience"),
        TenantScope::Global,
        now,
    );
    StoredSagaInstanceV2::new(
        SagaId::from_bytes(uuid_bytes(0x22)).expect("saga id"),
        database_id,
        Environment::new(ENVIRONMENT).expect("environment"),
        TenantScope::Global,
        lineage.clone(),
        ContractVersion::new(1).expect("version"),
        ContractBundleHash::from_bytes([0x11; 32]),
        PlanHash::from_bytes([0x22; 32]),
        "PlaceOrder",
        "CheckoutService",
        format_saga_delegated_actor_id(&lineage, "PlaceOrder", "CheckoutService")
            .expect("delegated actor"),
        10,
        IdempotencyKey::new("order-1").expect("idempotency key"),
        authority,
        SagaRevision::first(),
        SagaFencingToken::first(),
        SagaLifecycleStatusV1::RunningForward,
        0,
        false,
        0,
        now,
        None,
        vec![1, 2, 3],
        None,
        Vec::new(),
        None,
        None,
        now,
        now,
    )
    .expect("saga instance")
    .with_row_format(riffdb_types::SagaRowFormatV1::V2)
    .expect("saga row format")
}

/// Crash child for the test below: over a stopped daemon database, admits one
/// saga through a writer forced to the V1 saga encoding and aborts right after
/// the journal commit, so the V1 frame exists only in the journal.
#[test]
fn v1_saga_frame_crash_child() {
    let Some(path) = std::env::var_os(V1_SAGA_FRAME_PATH) else {
        return;
    };
    let store = RedbStore::open_with_test_controller(
        Path::new(&path),
        riffdb_storage_redb::RedbTestController::abort_after_commit(
            riffdb_storage_redb::RedbTestOperation::ApplicationInstallationCampaign,
        ),
    )
    .expect("open stopped daemon database with the armed failpoint");
    let (ports, database_id) = open_operational_offline_store(store);
    assert!(ports.write_legacy_saga_rows_for_test());
    let _ = riffdb_storage_api::SagaCoordinationRepository::admit_or_get_saga(
        &ports,
        &v1_fixture_saga(database_id),
        riffdb_types::FieldId::new(1).unwrap(),
    );
    panic!("the armed crash after the journal commit did not run");
}

/// A saga row in the V1 encoding on a Fresh V3 store (`ADR-0381` decision
/// 11), read by a startup that validates completely (here the store's first
/// complete validation never finished), is the typed `RDB-FORMAT-0101`
/// refusal naming the saga encoding, never the origin refusal: the store's
/// markers, catalog and origin are this release's. riffdbd never reaches
/// readiness, and every later start refuses the same way.
// req: SGC-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_riffdbd_refuses_a_v1_saga_row_as_an_earlier_saga_encoding() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
    let capability_keys_path = temporary.path().join("capability.keys");
    let idempotency_keys_path = temporary.path().join("idempotency.keys");
    write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;

    let mut first_process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let _ = first_process.wait_for_ready_address()?;
    first_process.shutdown_cleanly()?;

    let child = Command::new(std::env::current_exe()?)
        .arg("--exact")
        .arg("v1_saga_frame_crash_child")
        .env(V1_SAGA_FRAME_PATH, &database_path)
        .stdin(Stdio::null())
        .output()?;
    assert!(
        !child.status.success(),
        "the armed V1 saga child must abort"
    );
    {
        use std::os::unix::process::ExitStatusExt;
        const SIGABRT: i32 = 6;
        assert_eq!(
            child.status.signal(),
            Some(SIGABRT),
            "the V1 saga child must die at its failpoint: {}",
            String::from_utf8_lossy(&child.stderr)
        );
    }
    riffdb_storage_redb::withdraw_completed_validation_fixture(&database_path)?;

    for attempt in ["first", "second"] {
        let mut refused_process = ServerProcess::spawn(
            &database_path,
            &capability_keys_path,
            &idempotency_keys_path,
        )?;
        let status = refused_process.wait_for_exit(PROCESS_START_TIMEOUT)?;
        assert!(
            !status.success(),
            "riffdbd served a store holding a V1 saga row on the {attempt} start"
        );
        assert!(
            refused_process.wait_for_ready_address().is_err(),
            "riffdbd reported readiness before refusing on the {attempt} start"
        );
        let lines = refused_process.stderr_lines();
        let failure = lines
            .iter()
            .find(|line| line.contains("RDB-LOG-0004"))
            .unwrap_or_else(|| panic!("no failure event: {lines:?}"));
        assert!(
            failure.contains(
                "RDB-FORMAT-0101: unsupported_format: the store holds a saga row encoding this release does not read; reason=earlier_saga_encoding binary=alpha-"
            ) && failure.contains("action=create_new_database")
                && failure.contains("the logical content and format markers are unchanged"),
            "the V1 saga refusal is not the typed saga-encoding refusal: {failure}"
        );
        assert!(
            !failure.contains("origin=not_fresh_v3")
                && !failure.contains("written by another release")
                && !failure.contains("no row and no marker was changed"),
            "the V1 saga refusal misstates its cause: {failure}"
        );
        assert!(
            !failure.contains(temporary.path().to_string_lossy().as_ref()),
            "the refusal names the data directory: {failure}"
        );
    }
    Ok(())
}

#[test]
fn streamable_budget_fixture_compiles_and_proves_application_routing() {
    // Pins the fixture pair this file's pruned-history test deploys through
    // the real daemon: the contract compiles with a compiler-proved event
    // partition, and the reactive stream module compiles against it.
    let contract = compile_contract_source(STREAMABLE_BUDGET_CONTRACT)
        .expect("streamable budget contract compiles");
    let checked = ValidatedContractBundle::from_compiler_bundle(contract)
        .expect("streamable budget contract validates");
    let module = ValidatedReactiveModule::compile(BUDGET_STREAM_MODULE, &checked, &[])
        .expect("budget allocations stream module compiles");
    let _ = module.identity();
}

// req: STO-030, END-007, END-008
#[test]
fn shutdown_census_observes_retention_after_the_lane_joins() -> TestResult<()> {
    for enabled in [false, true] {
        let temporary = TemporaryDirectory::new()?;
        let database_path = temporary.path().join("riffdb.redb");
        let capability_keys_path = temporary.path().join("capability.keys");
        let idempotency_keys_path = temporary.path().join("idempotency.keys");
        let config_path = temporary.path().join("riffdb.toml");
        write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
        write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
        write_protected_file(
            &config_path,
            b"[maintenance.retention]\nretained_sequences = 4\nsequences_per_epoch = 2\n",
        )?;
        let mut process = ServerProcess::spawn_with_config(
            &database_path,
            &capability_keys_path,
            &idempotency_keys_path,
            enabled.then_some(config_path.as_path()),
        )?;
        process.wait_for_ready_address()?;
        process.shutdown_cleanly()?;

        let lines = process.stderr_lines();
        let releases = lines
            .iter()
            .filter(|line| line.starts_with("riffdb-shutdown-release-v1\t"))
            .collect::<Vec<_>>();
        assert_eq!(releases.len(), 2, "graph and process release observations");
        for line in releases {
            let states = line
                .split('\t')
                .filter_map(|field| field.strip_prefix("online_retention="))
                .collect::<Vec<_>>();
            assert_eq!(states, [if enabled { "cancelled" } else { "holding" }]);
        }
    }
    Ok(())
}

/// The text of a storage evidence line in either log format: the line itself
/// in text mode, the record's evidence in JSON mode (`ADR-0407` decision 2).
fn storage_evidence_text(line: &str, json: bool) -> TestResult<String> {
    if !json {
        return Ok(line.to_owned());
    }
    let record: serde_json::Value = serde_json::from_str(line)?;
    if record["schema"] != "riffdb.log/v1" || record["event_code"] != "RDB-LOG-0900" {
        return Err(test_failure(format!("not an evidence record: {line}")));
    }
    record["attributes"]["evidence"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| test_failure(format!("evidence record without evidence: {line}")))
}

/// `ADR-0407` decision 2: with online retention, a real daemon drains its
/// store's evidence outlet while it runs, and drains the released store once
/// more at shutdown (the backend read probe is recorded when the engine
/// drops), in text and JSON log formats alike, and loses nothing.
// req: END-007, END-008, END-010
#[test]
fn real_riffdbd_drains_storage_evidence_live_and_after_release_in_both_log_formats()
-> TestResult<()> {
    for format in ["text", "json"] {
        let temporary = TemporaryDirectory::new()?;
        let database_path = temporary.path().join("riffdb.redb");
        let capability_keys_path = temporary.path().join("capability.keys");
        let idempotency_keys_path = temporary.path().join("idempotency.keys");
        let config_path = temporary.path().join("riffdb.toml");
        write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
        write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
        write_protected_file(
            &config_path,
            b"[maintenance.retention]\nretained_sequences = 4\nsequences_per_epoch = 2\n",
        )?;
        let mut process = ServerProcess::spawn_with_environment(
            &database_path,
            &capability_keys_path,
            &idempotency_keys_path,
            Some(&config_path),
            &[
                ("RIFFDB_LOG_FORMAT", format),
                ("RIFFDB_LOG_LEVEL", "info"),
                ("RIFFDB_QUERY_EXECUTE_DIAGNOSTICS", "1"),
            ],
        )?;
        process.wait_for_ready_address()?;
        let json = format == "json";
        // Live: a retention sample reaches stderr before shutdown is asked.
        let live =
            storage_evidence_text(&process.next_storage_evidence(PROCESS_START_TIMEOUT)?, json)?;
        assert!(
            live.starts_with("riffdb-retention-"),
            "{format}: the first live storage evidence is not a retention sample: {live}"
        );
        process.shutdown_cleanly()?;

        let mut lines = vec![live];
        for line in process.remaining_storage_evidence() {
            lines.push(storage_evidence_text(&line, json)?);
        }
        assert!(
            lines
                .iter()
                .any(|line| line.starts_with("riffdb-backend-read-probe-v1\t")),
            "{format}: the released store's read probe was not drained: {lines:?}"
        );
        assert!(
            lines
                .iter()
                .all(|line| !line.starts_with("riffdb-storage-evidence-dropped-")),
            "{format}: storage evidence was lost: {lines:?}"
        );
    }
    Ok(())
}

/// `ADR-0407` decision 2 (review D3): with retention held and no outbox, no
/// worker runs that could drain storage evidence; the process drain tick
/// still emits a live sample before shutdown, in both log formats.
// req: END-007, END-008, END-010
#[cfg(feature = "test-fixtures")]
#[test]
fn real_riffdbd_drains_storage_evidence_with_held_retention_and_no_outbox() -> TestResult<()> {
    for format in ["text", "json"] {
        let temporary = TemporaryDirectory::new()?;
        let database_path = temporary.path().join("riffdb.redb");
        let capability_keys_path = temporary.path().join("capability.keys");
        let idempotency_keys_path = temporary.path().join("idempotency.keys");
        write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
        write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
        let mut process = ServerProcess::spawn_with_environment(
            &database_path,
            &capability_keys_path,
            &idempotency_keys_path,
            None,
            &[
                ("RIFFDB_LOG_FORMAT", format),
                ("RIFFDB_LOG_LEVEL", "info"),
                ("RIFFDB_TEST_STORAGE_EVIDENCE_SAMPLE", "1"),
            ],
        )?;
        process.wait_for_ready_address()?;
        let live = storage_evidence_text(
            &process.next_storage_evidence(PROCESS_START_TIMEOUT)?,
            format == "json",
        )?;
        assert_eq!(
            live, "riffdb-backend-read-probe-v1\t7\t7",
            "{format}: the live sample was not drained before shutdown"
        );
        process.shutdown_cleanly()?;
    }
    Ok(())
}

/// The refusal line `docs/upgrade-removal.md` quotes: a catalog V3 store with a
/// `.sagalog` beside it refuses to start with the closed `create_new_database`
/// remedy, and no path or stored value (`ADR-0381` decision 11, `ADR-0399`
/// decision 3).
// req: SGC-011
#[test]
fn catalog_v3_store_with_a_sagalog_refuses_start_as_an_unsupported_format() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
    let capability_keys_path = temporary.path().join("capability.keys");
    let idempotency_keys_path = temporary.path().join("idempotency.keys");
    write_protected_file(&capability_keys_path, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys_path, IDEMPOTENCY_KEY_DOCUMENT)?;
    let mut process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    process.wait_for_ready_address()?;
    process.shutdown_cleanly()?;

    // Any log: no release writes one beside a catalog V3 store.
    write_protected_file(&temporary.path().join("riffdb.redb.sagalog"), b"RDBSAGA1")?;
    let mut process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let status = process.wait_for_exit(PROCESS_START_TIMEOUT)?;
    assert!(!status.success(), "riffdbd started beside a .sagalog");
    let lines = process.stderr_lines();
    // The default start logs the refusal as the structured failure event, the
    // line `docs/upgrade-removal.md` quotes.
    let expected = concat!(
        "[server] server lifecycle failed ",
        r#"{"cause":"startup","class":"IncompatibleFormat","#,
        r#""diagnostic":"unsupported_format: this release does not open data "#,
        r#"written by another release; keep the earlier binary to read it and "#,
        r#"create a new database","#,
        r#""fix":"create_a_new_database_with_this_release","#,
        r#""remedy":"create_new_database"}"#,
    );
    let failure = lines
        .iter()
        .find(|line| line.contains("RDB-LOG-0004"))
        .unwrap_or_else(|| panic!("no failure event: {lines:?}"));
    assert!(
        failure.ends_with(&format!("RDB-LOG-0004 {expected}")),
        "the documented refusal event differs: {failure}"
    );
    for private in [
        temporary.path().to_string_lossy().as_ref(),
        "riffdb.redb",
        ".sagalog",
    ] {
        assert!(
            !failure.contains(private),
            "the refusal names {private}: {failure}"
        );
    }
    Ok(())
}

#[test]
fn startup_census_observer_waits_after_readiness_for_stderr_delivery() -> TestResult<()> {
    let (ready_sender, ready) = mpsc::sync_channel(1);
    let (startup_census_sender, startup_census) = mpsc::sync_channel(0);
    let expected = "riffdb-startup-stages-v1\tmode=complete_validation".to_owned();
    let produced = expected.clone();

    let observer = thread::spawn(move || -> TestResult<String> {
        ready
            .recv()
            .map_err(|_| test_failure("readiness sender disconnected"))?;
        receive_startup_census(&startup_census, Duration::from_secs(1))
    });

    ready_sender
        .send(())
        .map_err(|_| test_failure("readiness observer disconnected"))?;
    startup_census_sender
        .send(produced)
        .map_err(|_| test_failure("startup census observer disconnected"))?;

    let observed = observer
        .join()
        .map_err(|_| test_failure("startup census observer panicked"))??;
    assert_eq!(observed, expected);
    Ok(())
}

// A successful DeployReactiveModule publication must be able to record its OWN
// terminal audit record through the daemon.
//
// Regression (confirmed production defect): riffdb-storage-api's
// `validate_service_audit_phase_link` omitted `DeployReactiveModule` from its
// Succeeded/ControlPlane arm, so the coordinator's own Succeeded audit append
// failed `InvalidShape`. The module was already durably published, but the failed
// Succeeded finish mapped to `PublicError::outcome_unknown()` and the
// audit-unavailable readiness failure degraded the daemon. Falsifiability:
// removing `DeployReactiveModule` from that arm again turns the SUCCESS
// assertion below into an outcome_unknown failure, and the audit assertions
// below find no Succeeded record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_riffdbd_publishes_a_reactive_module_and_records_its_own_success_audit()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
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
    let root_metadata = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    let mut process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let address = process.wait_for_ready_address()?;
    let mut client = connect(address).await?;

    let bootstrap_created = bounded_rpc(
        "reactive publication bootstrap",
        client.create_bootstrap_capability(
            pruned_history_bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await?;
    let _ = created_bootstrap_transition(bootstrap_created)?;

    let deployment = bounded_rpc(
        "streamable budget contract deployment",
        client.deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: STREAMABLE_BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &root_metadata,
        ),
    )
    .await?;
    let Some(v1::deploy_contract_response::Result::Activated(active)) = deployment.result else {
        return Err(test_failure(
            "the streamable budget contract was not newly activated",
        ));
    };

    let filtered_stream = BUDGET_STREAM_MODULE
        .replace(
            "$organization_id: Budget.organization_id",
            "$organization_id: Budget.organization_id, $minimum_amount: Budget.approved_amount",
        )
        .replace(
            "matter_id, amount);",
            "matter_id, amount);\n    where event.amount > $minimum_amount;",
        );

    // A rejected Succeeded audit record cannot be
    // distinguished from a lost write by the caller, so it surfaces as the typed
    // outcome_unknown public error rather than a transport fault.
    let publication = match timeout(
        RPC_TIMEOUT,
        client.deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                contract: Some(app_v1::ContractSelector {
                    lineage: active.contract_lineage.clone(),
                    version: active.contract_version,
                    bundle_hash: active.bundle_hash.clone(),
                }),
                source: filtered_stream,
                query_module_hashes: Vec::new(),
                request_id: fresh_request_id_bytes()?,
            },
            &root_metadata,
        ),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            return Err(test_failure(format!(
                "DeployReactiveModule must report SUCCESS over the real daemon, got {error:?} \
                 (outcome_unknown here means the publication's own Succeeded audit record \
                 was rejected by the storage-side phase/link validator)"
            )));
        }
        Err(_) => return Err(test_failure("DeployReactiveModule exceeded its deadline")),
    };
    assert_eq!(
        publication.outcome,
        app_v1::ReactiveModuleDeploymentOutcome::Published as i32,
        "a first publication of the budget stream module must publish"
    );
    assert_eq!(publication.unavailable_query_module_hash, None);
    let descriptor = publication
        .module
        .ok_or_else(|| test_failure("a published module must return its descriptor"))?;
    assert_eq!(descriptor.contract_lineage, CONTRACT_LINEAGE);
    assert_eq!(descriptor.contract_version, CONTRACT_VERSION);
    assert_eq!(
        descriptor.operation_names,
        vec![BUDGET_STREAM_OPERATION.to_owned()]
    );
    let module_hash: [u8; 32] = descriptor
        .module_hash
        .clone()
        .try_into()
        .map_err(|_| test_failure("a module hash is exactly 32 bytes"))?;

    assert_decimal_stream_filter(&mut client, &root_metadata, &module_hash).await?;
    drop(client);
    process.shutdown_cleanly()?;

    // The durable proof: the daemon wrote BOTH lifecycle records for the
    // publication, and the terminal one names the authoritative transition.
    let records = reactive_publication_service_audits(&database_path);
    let started = records
        .iter()
        .filter(|(phase, _)| *phase == ServiceAuditPhaseV1::Started)
        .count();
    assert_eq!(
        started, 1,
        "the publication must record exactly one authenticated Started record"
    );
    let terminals = records
        .iter()
        .filter(|(phase, _)| *phase != ServiceAuditPhaseV1::Started)
        .collect::<Vec<_>>();
    let [(phase, link)] = terminals.as_slice() else {
        return Err(test_failure(format!(
            "the publication must record exactly one terminal audit record, got {terminals:?}"
        )));
    };
    assert_eq!(
        *phase,
        ServiceAuditPhaseV1::Succeeded,
        "a published module must record Succeeded, never a failure or uncertainty"
    );
    let ServiceAuditLinkV1::ControlPlane {
        administration_sequence,
    } = *link
    else {
        return Err(test_failure(format!(
            "a published module's success must name its administration transition, got {link:?}"
        )));
    };
    assert_eq!(
        reactive_administration_module_hash(&database_path, administration_sequence),
        Some(ReactiveModuleHash::from_bytes(module_hash)),
        "the linked administration sequence must name the exact published module"
    );
    Ok(())
}

// req: EVT-005, EVT-007
async fn assert_decimal_stream_filter(
    client: &mut RiffDbClient,
    root: &CallMetadata,
    module_hash: &[u8; 32],
) -> TestResult<()> {
    let create = CreateBudget {
        idempotency_key: "decimal-stream-create".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };
    let created = client
        .execute_with_retry(&create.idempotent_command()?, one_attempt(), root)
        .await?;
    assert_eq!(created.commit_sequence, 1);
    for (ordinal, coefficient) in [(1_u8, 100_i128), (2, 2_000)] {
        let allocate = AllocateBudget {
            idempotency_key: format!("decimal-stream-allocate-{ordinal}"),
            organization_id: ORGANIZATION_ID,
            fiscal_year: FISCAL_YEAR,
            matter_id: [ordinal; 16],
            amount: amount(coefficient)?,
        };
        let allocated = client
            .execute_with_retry(&allocate.idempotent_command()?, one_attempt(), root)
            .await?;
        assert_eq!(allocated.commit_sequence, u64::from(ordinal) + 1);
    }
    let capability = client
        .create_capability(consumer_capability_request(module_hash)?, root)
        .await?;
    let token = normal_capability_token(capability)?;
    let metadata = CallMetadata::authenticated(BearerCredential::new(&token)?);
    let mut request = consume_stream_request(module_hash)?;
    request.in_flight_limit = 1;
    request.selection.as_mut().unwrap().parameters.insert(
        0,
        v1::EventConsumerParameter {
            name: "minimum_amount".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::DecimalValue(v1::Decimal {
                    coefficient_twos_complement: 1_000_i16.to_be_bytes().to_vec(),
                    precision: Some(28),
                    scale: 2,
                })),
            }),
        },
    );
    let response = client
        .consume_event_stream(request.clone(), &metadata)
        .await?;
    let delivered = response
        .events
        .iter()
        .map(|event| {
            event
                .event
                .as_ref()
                .unwrap()
                .event_id
                .unwrap()
                .commit_sequence
        })
        .collect::<Vec<_>>();
    assert_eq!(
        delivered,
        [3],
        "the ordered decimal predicate selects only the larger event"
    );

    request.request_id = fresh_request_id_bytes()?;
    request.maximum_wait_nanos = 50_000_000;
    let blocked = client.consume_event_stream(request, &metadata).await?;
    assert!(
        blocked.events.is_empty(),
        "a live lease cannot be issued twice"
    );
    assert!(
        blocked.wait_timed_out,
        "a leased window must honor the requested wait"
    );
    Ok(())
}

/// Reads every `DeployReactiveModule` service-audit phase and link from the
/// stopped daemon database, in administration order.
fn reactive_publication_service_audits(
    database_path: &Path,
) -> Vec<(ServiceAuditPhaseV1, ServiceAuditLinkV1)> {
    scan_administration_audit_records(database_path)
        .into_iter()
        .filter_map(|record| match record {
            StoredAdministrationAuditRecordV1::Service(service)
                if service.operation() == ServiceOperationV1::DeployReactiveModule =>
            {
                Some((service.phase(), service.link()))
            }
            _ => None,
        })
        .collect()
}

/// Returns the module published by the reactive administration record at the
/// exact shared administration sequence, if that sequence names one.
fn reactive_administration_module_hash(
    database_path: &Path,
    administration_sequence: AdministrationSequence,
) -> Option<ReactiveModuleHash> {
    scan_administration_audit_records(database_path)
        .into_iter()
        .find_map(|record| match record {
            StoredAdministrationAuditRecordV1::ReactiveModule(published)
                if published.administration_sequence() == administration_sequence =>
            {
                Some(published.module_hash())
            }
            _ => None,
        })
}

// An idempotent REPUBLISH of an already published reactive module is a SUCCESS
// over the real daemon, and it must record one. Before this fix the
// already-published storage result carried no administration sequence, so the
// coordinator produced `transition_sequence: None`, the terminal audit degraded
// to `ControlPlaneTerminalAudit::Failed`, and a successful RPC durably wrote a
// **Failed** audit record -- while the catalog and query-module already-active
// arms recorded success from their original activation. Falsifiability: putting
// the arm back to sequence-less turns the terminal assertions below into a
// Failed/None record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_riffdbd_republishes_a_reactive_module_as_success_linking_the_original()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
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
    let root_metadata = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    let mut process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let address = process.wait_for_ready_address()?;
    let mut client = connect(address).await?;

    let bootstrap_created = bounded_rpc(
        "reactive republication bootstrap",
        client.create_bootstrap_capability(
            pruned_history_bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await?;
    let _ = created_bootstrap_transition(bootstrap_created)?;

    let deployment = bounded_rpc(
        "streamable budget contract deployment",
        client.deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: STREAMABLE_BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &root_metadata,
        ),
    )
    .await?;
    let Some(v1::deploy_contract_response::Result::Activated(active)) = deployment.result else {
        return Err(test_failure(
            "the streamable budget contract was not newly activated",
        ));
    };
    let contract = app_v1::ContractSelector {
        lineage: active.contract_lineage.clone(),
        version: active.contract_version,
        bundle_hash: active.bundle_hash.clone(),
    };

    let first = bounded_rpc(
        "first reactive publication",
        client.deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                contract: Some(contract.clone()),
                source: BUDGET_STREAM_MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: fresh_request_id_bytes()?,
            },
            &root_metadata,
        ),
    )
    .await?;
    assert_eq!(
        first.outcome,
        app_v1::ReactiveModuleDeploymentOutcome::Published as i32,
        "the first publication of the budget stream module must publish"
    );
    let first_descriptor = first
        .module
        .ok_or_else(|| test_failure("a published module must return its descriptor"))?;

    // The RPC under test: the identical module, a fresh request identity. No
    // durable module write happens, yet the invocation succeeded.
    let republication = match timeout(
        RPC_TIMEOUT,
        client.deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                contract: Some(contract),
                source: BUDGET_STREAM_MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: fresh_request_id_bytes()?,
            },
            &root_metadata,
        ),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            return Err(test_failure(format!(
                "an idempotent republish must report ALREADY_PUBLISHED over the real \
                 daemon, got {error:?}"
            )));
        }
        Err(_) => {
            return Err(test_failure(
                "the reactive republication exceeded its deadline",
            ));
        }
    };
    assert_eq!(
        republication.outcome,
        app_v1::ReactiveModuleDeploymentOutcome::AlreadyPublished as i32,
        "republishing the exact same module must report ALREADY_PUBLISHED"
    );
    assert_eq!(republication.unavailable_query_module_hash, None);
    let republished_descriptor = republication
        .module
        .ok_or_else(|| test_failure("a republished module must return its descriptor"))?;
    assert_eq!(
        republished_descriptor, first_descriptor,
        "an idempotent republish must describe the exact same module"
    );
    assert_eq!(republished_descriptor.contract_lineage, CONTRACT_LINEAGE);
    assert_eq!(republished_descriptor.contract_version, CONTRACT_VERSION);
    assert_eq!(
        republished_descriptor.operation_names,
        vec![BUDGET_STREAM_OPERATION.to_owned()]
    );
    let module_hash: [u8; 32] = republished_descriptor
        .module_hash
        .clone()
        .try_into()
        .map_err(|_| test_failure("a module hash is exactly 32 bytes"))?;
    let module_hash = ReactiveModuleHash::from_bytes(module_hash);

    drop(client);
    process.shutdown_cleanly()?;

    // The durable proof. Exactly ONE publication record exists -- the republish
    // wrote nothing -- and BOTH invocations recorded a Succeeded terminal whose
    // control-plane link names that one publication.
    let publications = scan_administration_audit_records(&database_path)
        .into_iter()
        .filter_map(|record| match record {
            StoredAdministrationAuditRecordV1::ReactiveModule(published) => Some(published),
            _ => None,
        })
        .collect::<Vec<_>>();
    let [publication] = publications.as_slice() else {
        return Err(test_failure(format!(
            "an idempotent republish must write no second publication record, got \
             {publications:?}"
        )));
    };
    assert_eq!(publication.module_hash(), module_hash);
    let original = publication.administration_sequence();

    let records = reactive_publication_service_audits(&database_path);
    let started = records
        .iter()
        .filter(|(phase, _)| *phase == ServiceAuditPhaseV1::Started)
        .count();
    assert_eq!(
        started, 2,
        "each publication attempt must record its own authenticated Started record"
    );
    let terminals = records
        .iter()
        .filter(|(phase, _)| *phase != ServiceAuditPhaseV1::Started)
        .collect::<Vec<_>>();
    let [
        (publish_phase, publish_link),
        (republish_phase, republish_link),
    ] = terminals.as_slice()
    else {
        return Err(test_failure(format!(
            "two attempts must record exactly two terminal records, got {terminals:?}"
        )));
    };
    assert_eq!(
        *publish_phase,
        ServiceAuditPhaseV1::Succeeded,
        "the first publication must record Succeeded"
    );
    assert_eq!(
        *republish_phase,
        ServiceAuditPhaseV1::Succeeded,
        "an idempotent republish is a SUCCESS and must never record a failure"
    );
    let expected_link = ServiceAuditLinkV1::ControlPlane {
        administration_sequence: original,
    };
    assert_eq!(
        *publish_link, expected_link,
        "the publication's success must name its own transition"
    );
    assert_eq!(
        *republish_link, expected_link,
        "the republish's success must name the ORIGINAL publication's transition"
    );
    assert_eq!(
        reactive_administration_module_hash(&database_path, original),
        Some(module_hash),
        "the linked administration sequence must name the exact published module"
    );

    // The linked record is older than the invocation that names it, exactly as a
    // catalog or query-module replay success is. The startup structural pass must
    // still validate the stopped database clean.
    let mut session = RedbStore::open(&database_path)
        .expect("reopen the stopped daemon database")
        .begin_structural_evidence(daemon_startup_inputs())
        .expect("begin structural evidence");
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let mut findings = Vec::new();
    while let StructuralEvidencePage::Page {
        findings: page,
        next,
        ..
    } = session
        .read_structural_evidence(cursor, EvidencePageLimit::new(256).expect("page limit"))
        .expect("structural page")
    {
        findings.extend(page);
        cursor = next;
    }
    assert!(
        findings.is_empty(),
        "a republished module's linked success must validate clean, got {findings:?}"
    );
    Ok(())
}

/// Scans the complete shared administration stream off a stopped database.
fn scan_administration_audit_records(
    database_path: &Path,
) -> Vec<StoredAdministrationAuditRecordV1> {
    let ports = open_operational_offline(database_path);
    let limit = StorageScanLimit::new(64).expect("bounded administration scan limit");
    let mut collected = Vec::new();
    let mut after = None;
    loop {
        match ports
            .scan_administration_audit(AdministrationAuditScanRequest::new(after, limit))
            .expect("scan the shared administration stream")
        {
            AdministrationAuditScan::Page {
                records,
                next_after,
            } => {
                collected.extend(records.into_iter().map(|item| item.into_parts().0));
                after = Some(next_after);
            }
            AdministrationAuditScan::ExactEnd { records } => {
                collected.extend(records.into_iter().map(|item| item.into_parts().0));
                break;
            }
        }
    }
    collected
}

// Covers RT-A/RT-B owed tail: end-to-end typed pruned reads over a REAL pruned
// database through the composed daemon (service + server read adapters + gRPC).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_riffdbd_serves_typed_history_pruned_replay_and_consumer_after_offline_prune()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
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
    let root_metadata = CallMetadata::authenticated(bearer_credential(&retained_bootstrap)?);

    // ---- Process A: build REAL event history through the daemon. ----
    let mut first_process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let first_address = first_process.wait_for_ready_address()?;
    let mut first_client = connect(first_address).await?;

    let bootstrap_created = bounded_rpc(
        "pruned-history bootstrap",
        first_client.create_bootstrap_capability(
            pruned_history_bootstrap_request(&retained_bootstrap)?,
            &bootstrap_metadata(&retained_bootstrap)?,
        ),
    )
    .await?;
    let _ = created_bootstrap_transition(bootstrap_created)?;

    let deployment = bounded_rpc(
        "streamable budget contract deployment",
        first_client.deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: STREAMABLE_BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &root_metadata,
        ),
    )
    .await?;
    let Some(v1::deploy_contract_response::Result::Activated(active_contract)) = deployment.result
    else {
        return Err(test_failure(
            "the streamable budget contract was not newly activated",
        ));
    };

    // Commit sequence 1 (no event), then 2/3/4 (one BudgetAllocated each).
    // The streamable contract's plans differ from the generated bindings'
    // pinned plan hashes (the event carries a compiler-proved partition), so
    // commands run through the generic transport envelope without generated
    // outcome decoding — the same pattern as the indexed-contract test above.
    let create = CreateBudget {
        idempotency_key: "p1-pruned-create-budget".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };
    let created = bounded_rpc(
        "pruned-history CreateBudget",
        first_client.execute_with_retry(
            &create.idempotent_command()?,
            one_attempt(),
            &root_metadata,
        ),
    )
    .await?;
    assert_eq!(
        created.status,
        v1::execute_command_response::CompletionStatus::Committed as i32
    );
    assert_eq!(created.commit_sequence, 1);
    for (ordinal, expected_sequence) in [(1_u8, 2_u64), (2, 3), (3, 4)] {
        let mut matter_id = MATTER_ID;
        matter_id[0] = ordinal;
        let allocate = AllocateBudget {
            idempotency_key: format!("p1-pruned-allocate-{ordinal}"),
            organization_id: ORGANIZATION_ID,
            fiscal_year: FISCAL_YEAR,
            matter_id,
            amount: amount(ALLOCATED_MINOR_UNITS)?,
        };
        let allocated = bounded_rpc(
            "pruned-history AllocateBudget",
            first_client.execute_with_retry(
                &allocate.idempotent_command()?,
                one_attempt(),
                &root_metadata,
            ),
        )
        .await?;
        assert_eq!(
            allocated.status,
            v1::execute_command_response::CompletionStatus::Committed as i32
        );
        assert_eq!(allocated.commit_sequence, expected_sequence);
    }

    // Baseline replay over live history: exactly the three allocation events.
    let baseline = replayed_event_page(
        bounded_rpc(
            "baseline event replay before prune",
            first_client.replay_events(budget_replay_request(None)?, &root_metadata),
        )
        .await?,
    )?;
    assert_eq!(
        replayed_commit_sequences(&baseline)?,
        vec![2, 3, 4],
        "live history must replay one BudgetAllocated per allocation commit"
    );
    let boundary_event_id = baseline.items[0]
        .event_id
        .ok_or_else(|| test_failure("baseline replay item omitted its event ID"))?;

    // The reactive stream module is published through the daemon's own
    // DeployReactiveModule RPC, over the live process, before shutdown. This
    // path used to be unusable: the storage-side phase/link validators omitted
    // DeployReactiveModule, so the publication's Succeeded audit record was
    // rejected and the RPC reported outcome_unknown for an already durable
    // module. This test previously routed around it by publishing offline
    // through the storage repository.
    let publication = bounded_rpc(
        "pruned-history stream module publication",
        first_client.deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                contract: Some(app_v1::ContractSelector {
                    lineage: active_contract.contract_lineage.clone(),
                    version: active_contract.contract_version,
                    bundle_hash: active_contract.bundle_hash.clone(),
                }),
                source: BUDGET_STREAM_MODULE.to_owned(),
                query_module_hashes: Vec::new(),
                request_id: fresh_request_id_bytes()?,
            },
            &root_metadata,
        ),
    )
    .await?;
    assert_eq!(
        publication.outcome,
        app_v1::ReactiveModuleDeploymentOutcome::Published as i32,
        "the stream module must publish through the live daemon"
    );
    let module_hash = publication
        .module
        .ok_or_else(|| test_failure("a published module must return its descriptor"))?
        .module_hash;

    drop(first_client);
    first_process.shutdown_cleanly()?;

    // ---- Offline: deliver the outbox, obtain fencing, prune sequences 1-2. ----
    // Undelivered outbox intents fence retention (fail toward NOT deleting),
    // so the operator flow drains them through the real claim/succeed
    // transitions before the watermark may cover their commits.
    let delivered = drain_outbox_offline(&database_path);
    assert_eq!(
        delivered, 3,
        "each allocation event must carry exactly one pending outbox intent"
    );
    let retention = RedbOfflineRetention::bind(&database_path);
    let status = retention
        .status()
        .map_err(|error| test_failure(format!("retention status failed: {error:?}")))?;
    assert_eq!(
        status.max_permissible_watermark,
        Some(4),
        "with the outbox drained and no projections, fencing must permit the durable head"
    );
    let status = retention
        .prune_to(2)
        .map_err(|error| test_failure(format!("offline prune failed: {error:?}")))?;
    assert_eq!(status.watermark_sequence, 2);
    assert!(status.tombstone_count >= 1);

    // ---- Process B: the SAME pruned database serves through the daemon. ----
    let mut second_process = ServerProcess::spawn(
        &database_path,
        &capability_keys_path,
        &idempotency_keys_path,
    )?;
    let second_address = second_process.wait_for_ready_address()?;
    let mut second_client = connect(second_address).await?;

    // The consumer capability binds the published module hash; created through
    // the restarted daemon so consumption exercises the full live wire path.
    let consumer_capability = match timeout(
        RPC_TIMEOUT,
        second_client.create_capability(consumer_capability_request(&module_hash)?, &root_metadata),
    )
    .await
    {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => {
            return Err(test_failure(format!(
                "stream consumer capability creation failed: {error:?}"
            )));
        }
        Err(_) => return Err(test_failure("capability creation exceeded its deadline")),
    };
    let consumer_token = normal_capability_token(consumer_capability)?;
    let consumer_metadata = CallMetadata::authenticated(BearerCredential::new(&consumer_token)?);

    // A replay window resolving below the watermark yields the TYPED
    // history_pruned public error (RDB-HISTORY-0102) — never integrity or an
    // internal defect. Falsifiability: re-neutering the server read-adapter
    // mapping (Storage(HistoryPruned) -> Integrity) fails THIS assertion.
    let pruned_replay = bounded_rpc_error(
        "below-watermark event replay",
        second_client.replay_events(budget_replay_request(None)?, &root_metadata),
    )
    .await?;
    assert_history_pruned(pruned_replay, "below-watermark replay")?;

    // A window entirely above the watermark serves normally on the SAME
    // database: exactly the baseline tail, byte-for-byte.
    let retained = replayed_event_page(
        bounded_rpc(
            "above-watermark event replay",
            second_client.replay_events(
                budget_replay_request(Some(boundary_event_id))?,
                &root_metadata,
            ),
        )
        .await?,
    )?;
    assert_eq!(
        retained.items,
        baseline.items[1..],
        "retained events above the watermark must serve unchanged after the prune"
    );

    // F4: a consumer registered AFTER the prune resolves its first window from
    // the stream start — below the watermark. That is a correct-request client
    // outcome (typed history_pruned), never an internal defect.
    let pruned_consume = bounded_rpc_error(
        "below-watermark consumer window",
        second_client
            .consume_event_stream(consume_stream_request(&module_hash)?, &consumer_metadata),
    )
    .await?;
    assert_history_pruned(pruned_consume, "below-watermark consumer window")?;

    // The typed outcomes are client errors: the daemon stays healthy and keeps
    // serving retained history afterwards.
    let after_errors = replayed_event_page(
        bounded_rpc(
            "post-error event replay",
            second_client.replay_events(
                budget_replay_request(Some(boundary_event_id))?,
                &root_metadata,
            ),
        )
        .await?,
    )?;
    assert_eq!(after_errors.items, baseline.items[1..]);

    second_process.shutdown_cleanly()?;
    drop(second_client);
    Ok(())
}

/// Awaits an RPC that MUST fail, returning its typed client error.
async fn bounded_rpc_error<T>(
    label: &'static str,
    future: impl Future<Output = Result<T, ClientError>>,
) -> TestResult<ClientError> {
    match timeout(RPC_TIMEOUT, future).await {
        Ok(Err(error)) => Ok(error),
        Ok(Ok(_)) => Err(test_failure(format!("{label} unexpectedly succeeded"))),
        Err(_) => Err(test_failure(format!("{label} exceeded its deadline"))),
    }
}

fn assert_history_pruned(error: ClientError, label: &str) -> TestResult<()> {
    match error {
        ClientError::Public(public) if public.kind() == PublicErrorKind::HistoryPruned => Ok(()),
        other => Err(test_failure(format!(
            "{label} must surface the typed history_pruned public error \
             (RDB-HISTORY-0102), got {other:?}"
        ))),
    }
}

fn pruned_history_bootstrap_request(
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
        principal_id: "p1-pruned-maintainer".to_owned(),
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
                // ReplayEvents/TailEvents are operator reads gated on ReadCommit.
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadCommit(v1::Unit {})),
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
                field_ids: vec![1, 2, 3, 4, 5],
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

fn consumer_capability_request(module_hash: &[u8]) -> TestResult<v1::CreateCapabilityRequest> {
    use v1::capability_permission::Permission;

    Ok(v1::CreateCapabilityRequest {
        request_id: fresh_request_id_bytes()?,
        mode: v1::CapabilityCreateMode::Normal as i32,
        capability_id: generate_capability_id()?.into_bytes().to_vec(),
        principal_id: "p1-pruned-consumer".to_owned(),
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
            // Canonical permission order: ReadHealth (15) precedes
            // ConsumeEventStream (27).
            permissions: vec![
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadHealth(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ConsumeEventStream(
                        v1::ReactiveOperationPermission {
                            contract_lineage: CONTRACT_LINEAGE.to_owned(),
                            reactive_module_hash: module_hash.to_vec(),
                            operation_name: BUDGET_STREAM_OPERATION.to_owned(),
                        },
                    )),
                },
            ],
            field_visibility: vec![v1::EntityFieldVisibility {
                contract_lineage: CONTRACT_LINEAGE.to_owned(),
                entity_type_id: 1,
                field_ids: vec![1, 2, 3, 4, 5],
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

fn organization_uuid_value() -> v1::Value {
    v1::Value {
        kind: Some(v1::value::Kind::UuidValue(ORGANIZATION_ID.to_vec())),
    }
}

fn budget_replay_request(after: Option<v1::EventId>) -> TestResult<v1::ReplayEventsRequest> {
    Ok(v1::ReplayEventsRequest {
        request_id: fresh_request_id_bytes()?,
        selection: Some(v1::EventSelection {
            event_name: "BudgetAllocated".to_owned(),
            partition: vec![v1::EventPartitionComponent {
                name: "organization_id".to_owned(),
                value: Some(organization_uuid_value()),
            }],
            selected_fields: vec!["matter_id".to_owned(), "amount".to_owned()],
        }),
        after_event_id: after,
        page: Some(v1::PageRequest {
            limit: Some(10),
            cursor: None,
        }),
        observed_history_incarnation: 0,
    })
}

fn consume_stream_request(module_hash: &[u8]) -> TestResult<v1::ConsumeEventStreamRequest> {
    Ok(v1::ConsumeEventStreamRequest {
        request_id: fresh_request_id_bytes()?,
        selection: Some(v1::EventConsumerSelection {
            reactive_module_hash: module_hash.to_vec(),
            operation_name: BUDGET_STREAM_OPERATION.to_owned(),
            parameters: vec![v1::EventConsumerParameter {
                name: "organization_id".to_owned(),
                value: Some(organization_uuid_value()),
            }],
            consumer_name: PRUNED_CONSUMER_NAME.to_owned(),
        }),
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 30,
        maximum_wait_nanos: 0,
        progress_cursor: Vec::new(),
    })
}

fn replayed_event_page(response: v1::ReplayEventsResponse) -> TestResult<v1::EventPage> {
    response
        .page
        .ok_or_else(|| test_failure("event replay omitted its page"))
}

async fn bootstrap_contract_process(
    temporary: &TemporaryDirectory,
    source: &str,
) -> TestResult<(ServerProcess, SocketAddr, RiffDbClient, CallMetadata)> {
    bootstrap_contract_process_with_config(temporary, source, None).await
}

async fn bootstrap_contract_process_with_config(
    temporary: &TemporaryDirectory,
    source: &str,
    config_path: Option<&Path>,
) -> TestResult<(ServerProcess, SocketAddr, RiffDbClient, CallMetadata)> {
    use v1::capability_permission::Permission;

    let database_path = temporary.path().join("riffdb.redb");
    let capability_keys = temporary.path().join("capability.keys");
    let idempotency_keys = temporary.path().join("idempotency.keys");
    let bootstrap_path = temporary.path().join("bootstrap.credential");
    write_protected_file(&capability_keys, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys, IDEMPOTENCY_KEY_DOCUMENT)?;
    let generated = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    write_protected_file(&bootstrap_path, generated.render_document().expose_secret())?;
    let bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
    let root = CallMetadata::authenticated(bearer_credential(&bootstrap)?);
    let compiled = compile_contract_source(source)?;
    let mut bootstrap_request = pruned_history_bootstrap_request(&bootstrap)?;
    let grant = bootstrap_request.grant.as_mut().unwrap();
    grant.field_visibility.clear();
    grant.permissions = [
        Permission::ReadContract(v1::Unit {}),
        Permission::DeployContract(v1::Unit {}),
    ]
    .into_iter()
    .chain(compiled.commands().iter().map(|command| {
        Permission::InvokeCommand(v1::LineageScopedStableId {
            contract_lineage: compiled.lineage().as_str().to_owned(),
            stable_id: command.command_id().get(),
        })
    }))
    .chain([Permission::AdministerCapabilities(v1::Unit {})])
    .chain(compiled.schema().saga_plans().iter().map(|saga| {
        Permission::ExecuteSaga(v1::SagaPermission {
            contract_lineage: compiled.lineage().as_str().to_owned(),
            saga_name: saga.name().to_owned(),
        })
    }))
    .map(|permission| v1::CapabilityPermission {
        permission: Some(permission),
    })
    .collect();

    let process = ServerProcess::spawn_with_config(
        &database_path,
        &capability_keys,
        &idempotency_keys,
        config_path,
    )?;
    let address = process.wait_for_ready_address()?;
    let mut client = connect(address).await?;
    client
        .create_bootstrap_capability(bootstrap_request, &bootstrap_metadata(&bootstrap)?)
        .await
        .map_err(|error| test_failure(format!("fixture bootstrap: {error:?}")))?;
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: source.to_owned(),
                ..Default::default()
            },
            &root,
        )
        .await
        .map_err(|error| test_failure(format!("fixture deploy: {error:?}")))?;
    assert!(matches!(
        deployed.result,
        Some(v1::deploy_contract_response::Result::Activated(_))
    ));
    Ok((process, address, client, root))
}

/// ADR-0384 decision 6 as ADR-0399 amends it: a first daemon start creates a
/// catalog V3 store, the only catalog, and the whole single-node path runs
/// over it in both commit profiles: bootstrap capability, contract
/// deployment, a command commit, an offline reopen through catalog
/// validation, and an idempotent replay after a daemon restart.
/// `scripts/check-catalog-v3-leg` requires this test.
// req: CVT-001, CVT-014
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn daemon_first_start_creates_a_catalog_v3_store() -> TestResult<()> {
    use riffdb_storage_api::ReplicationPrimaryAdmissionReadPort;
    let expected_catalog = riffdb_storage_api::AuthoritativeStateCatalogV3.digest();
    for (profile, durability) in [(None, "group"), (Some("hardened"), "sync")] {
        let temporary = TemporaryDirectory::new()?;
        let database_path = temporary.path().join("riffdb.redb");
        let config_path = temporary.path().join("riffdb.toml");
        if let Some(profile) = profile {
            write_protected_file(
                &config_path,
                format!("[server]\nredb_commit_profile = \"{profile}\"\n").as_bytes(),
            )?;
        }
        let config = profile.map(|_| config_path.as_path());
        let (mut process, _, mut client, root) =
            bootstrap_contract_process_with_config(&temporary, BUDGET_CONTRACT, config).await?;
        let create = CreateBudget {
            idempotency_key: "cvt-create-budget".to_owned(),
            organization_id: ORGANIZATION_ID,
            fiscal_year: FISCAL_YEAR,
            approved_amount: amount(APPROVED_MINOR_UNITS)?,
        };
        let created = bounded_rpc(
            "CreateBudget",
            client.execute_generated(&create, one_attempt(), &root),
        )
        .await?;
        assert_eq!(
            created.response().status,
            v1::execute_command_response::CompletionStatus::Committed as i32
        );
        assert_eq!(created.response().durability_mode, durability);
        drop(client);
        process.shutdown_cleanly()?;

        let ports = open_operational_offline(&database_path);
        let admission = ports.read_replication_primary_admission()?;
        assert_eq!(
            admission.lineage().catalog_digest(),
            expected_catalog,
            "first start created a store of the wrong catalog ({profile:?})"
        );
        assert!(admission.fence().is_none());
        drop(ports);

        let mut process = ServerProcess::spawn_with_config(
            &database_path,
            &temporary.path().join("capability.keys"),
            &temporary.path().join("idempotency.keys"),
            config,
        )?;
        let address = process.wait_for_ready_address()?;
        let mut client = connect(address).await?;
        let replayed = bounded_rpc(
            "CreateBudget replay after restart",
            client.execute_generated(&create, one_attempt(), &root),
        )
        .await?;
        assert_eq!(
            replayed.response().status,
            v1::execute_command_response::CompletionStatus::Replayed as i32
        );
        assert_eq!(
            replayed.response().commit_sequence,
            created.response().commit_sequence
        );
        drop(client);
        process.shutdown_cleanly()?;
    }
    Ok(())
}

fn normal_capability_metadata(response: v1::CreateCapabilityResponse) -> TestResult<CallMetadata> {
    let Some(v1::create_capability_response::Result::Normal(result)) = response.result else {
        return Err("expected an ordinary capability result".into());
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err("expected an issued capability".into());
    };
    Ok(CallMetadata::authenticated(BearerCredential::new(
        &created.token,
    )?))
}

/// ADR-0116 keeps events that no current entity row governs "unavailable to
/// ordinary protected consumers", and ADR-0111 Amendment 1 makes a protected
/// projected read deny or fail closed before projection execution rather than
/// return a post-filtered aggregate. No policy-safe event-projection provider
/// exists, so a row-policy reader is refused every event projection, anchored
/// (`Totals`) or not (`PublicTotals`), through both the named projected-table
/// query and the raw `QueryProjection` RPC. Here `PublicTotals` aggregates an
/// unanchored event emitted for another owner's hidden document. A principal
/// without row policy still reads the same projection on both paths.
// req: SEC-001, PRJ-002, RAP-006, RAP-007, RAP-008
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_policy_reader_cannot_read_an_event_projection_of_unanchored_events() -> TestResult<()>
{
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationContract, ApplicationUuid, ApplicationValue, NamedQuery,
        QueryOptions, StableApplicationClient,
    };
    use std::collections::BTreeMap;
    use v1::capability_permission::Permission;

    const SOURCE: &str = r#"
contract ProtectedProjection version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field owner_id: uuid
  }
  event Added {
    partition_by (org_id)
    policy_anchor current Document(org_id: org_id, doc_id: doc_id)
    org_id: uuid
    doc_id: uuid
    amount: i64
  }
  event PublicAdded {
    partition_by (org_id)
    org_id: uuid
    amount: i64
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  row policy Ownership on Document {
    allow read when owner_id == principal.id
    allow create when true
  }
  command CreateDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    idempotency_key request_key
    create Document(org_id, doc_id) as stored else Exists {}
    set stored.owner_id = owner_id
    emit Added { org_id: org_id, doc_id: doc_id, amount: 7 }
    emit PublicAdded { org_id: org_id, amount: 7 }
    return Created {}
  }
  projection Totals {
    source event Added
    key (org_id)
    measure value = sum(amount)
    frontier transactionally_ordered
  }
  projection PublicTotals {
    source event PublicAdded
    key (org_id)
    measure value = sum(amount)
    frontier transactionally_ordered
  }
}
"#;
    const PROTECTED_QUERY: &str = r#"
query TotalsForOrg($org_id: Document.org_id) {
  source projected Totals
  freshness causal inherit_session_commit true max_wait_ms 2000
  many totals from Totals where org_id == $org_id order by org_id asc take 16
  return Found { totals: totals { org_id value } }
  outcomes Found
}
"#;
    const PUBLIC_QUERY: &str = r#"
query PublicTotalsForOrg($org_id: Document.org_id) {
  source projected PublicTotals
  freshness causal inherit_session_commit true max_wait_ms 2000
  many totals from PublicTotals where org_id == $org_id order by org_id asc take 16
  return Found { totals: totals { org_id value } }
  outcomes Found
}
"#;
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, mut client, admin) =
        bootstrap_contract_process(&temporary, SOURCE).await?;
    let bundle = compile_contract_source(SOURCE)?;
    let lineage = bundle.lineage().as_str().to_owned();
    let entity = &bundle.schema().entities()[0];
    let create_command = bundle
        .commands()
        .iter()
        .find(|command| command.name() == "CreateDocument")
        .expect("CreateDocument command");
    let projection_id = |name: &str| {
        bundle
            .projections()
            .iter()
            .find(|projection| projection.name() == name)
            .map(|projection| projection.projection_id().get())
            .expect("declared projection")
    };
    let totals_projection = projection_id("Totals");
    let public_projection = projection_id("PublicTotals");
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "totals".into(),
                module_version: 1,
                queries: vec![
                    app_v1::NamedQuerySource {
                        name: "PublicTotalsForOrg".into(),
                        source: PUBLIC_QUERY.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "TotalsForOrg".into(),
                        source: PROTECTED_QUERY.into(),
                    },
                ],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await?;
    assert_eq!(
        module.outcome,
        app_v1::QueryModuleDeploymentOutcome::Activated as i32,
        "{module:?}"
    );
    let module_hash: [u8; 32] = module.module.unwrap().module_hash.try_into().unwrap();
    let org = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x31; 16]));
    let owner = ApplicationValue::Uuid(ApplicationUuid::from_text(
        "018f0000-0000-7000-8000-000000000103",
    )?);
    let mut field_ids: Vec<u32> = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect();
    field_ids.sort_unstable();
    let writer_role = vec![0x50; 32];
    let writer_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: [
            Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: create_command.command_id().get(),
            }),
            Permission::ApplicationRoleIdentity(writer_role.clone()),
        ]
        .into_iter()
        .map(|permission| v1::CapabilityPermission {
            permission: Some(permission),
        })
        .collect(),
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: lineage.clone(),
            entity_type_id: entity.id().get(),
            field_ids,
            secret_field_ids: vec![],
        }],
        max_scan_rows: 100,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: writer_role,
            principal_facts: vec![],
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: lineage.clone(),
                policy_name: "Ownership".to_owned(),
                entity_type_id: entity.id().get(),
                operations: vec![v1::CapabilityRowPolicyOperation::Create as i32],
            }],
        }),
        ..Default::default()
    };
    let created_writer = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: "018f0000-0000-7000-8000-000000000103".to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(writer_grant),
                rotates_capability_id: None,
            },
            &admin,
        )
        .await?;
    let writer = normal_capability_metadata(created_writer)?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let written = stable
        .execute_command(
            ApplicationCommand::new(
                "CreateDocument",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".into(),
                        ApplicationValue::String("hidden-document".into()),
                    ),
                    ("org_id".into(), org.clone()),
                    (
                        "doc_id".into(),
                        ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x51; 16])),
                    ),
                    ("owner_id".into(), owner),
                ]),
            )?,
            one_attempt(),
            &writer,
        )
        .await?;
    assert_eq!(written.outcome.as_deref(), Some("Created"));
    let head = written.commit_sequence.unwrap();
    let reader_role = vec![0x51; 32];
    let reader_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: riffdb_client_rust::canonicalize_capability_permissions(
            [
                Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                    contract_lineage: lineage.clone(),
                    query_module_hash: module_hash.to_vec(),
                    query_name: "TotalsForOrg".to_owned(),
                }),
                Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                    contract_lineage: lineage.clone(),
                    query_module_hash: module_hash.to_vec(),
                    query_name: "PublicTotalsForOrg".to_owned(),
                }),
                Permission::QueryProjection(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: totals_projection,
                }),
                Permission::QueryProjection(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: public_projection,
                }),
                Permission::ApplicationRoleIdentity(reader_role.clone()),
            ]
            .into_iter()
            .map(|permission| v1::CapabilityPermission {
                permission: Some(permission),
            })
            .collect(),
        )?,
        max_scan_rows: 100,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: reader_role,
            principal_facts: vec![],
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: lineage.clone(),
                policy_name: "Ownership".to_owned(),
                entity_type_id: entity.id().get(),
                operations: vec![v1::CapabilityRowPolicyOperation::Read as i32],
            }],
        }),
        ..Default::default()
    };
    let created = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: "018f0000-0000-7000-8000-000000000104".to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(reader_grant),
                rotates_capability_id: None,
            },
            &admin,
        )
        .await?;
    let reader = normal_capability_metadata(created)?;
    let unrestricted_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: riffdb_client_rust::canonicalize_capability_permissions(
            [
                Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                    contract_lineage: lineage.clone(),
                    query_module_hash: module_hash.to_vec(),
                    query_name: "PublicTotalsForOrg".to_owned(),
                }),
                Permission::QueryProjection(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: public_projection,
                }),
            ]
            .into_iter()
            .map(|permission| v1::CapabilityPermission {
                permission: Some(permission),
            })
            .collect(),
        )?,
        max_scan_rows: 100,
        ..Default::default()
    };
    let created_unrestricted = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: "018f0000-0000-7000-8000-000000000105".to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(unrestricted_grant),
                rotates_capability_id: None,
            },
            &admin,
        )
        .await?;
    let unrestricted = normal_capability_metadata(created_unrestricted)?;
    let named = |query_name: &str| -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Active,
            query_name,
            Some(module_hash),
            BTreeMap::from([("org_id".into(), org.clone())]),
            None,
        )?
        .with_options(QueryOptions::new().read_after_commit(head))?)
    };
    let raw = |projection: u32| -> TestResult<v1::QueryProjectionRequest> {
        Ok(v1::QueryProjectionRequest {
            request_id: fresh_request_id_bytes()?,
            contract: Some(v1::ContractSelection {
                selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
            }),
            projection_id: projection,
            leading_components: Vec::new(),
            required_sequence: Some(head),
            wait_nanos: 2_000_000_000,
            page: Some(v1::PageRequest {
                limit: Some(16),
                cursor: None,
            }),
        })
    };

    // A principal without row policy keeps reading the unanchored projection.
    let public_result = stable
        .execute_named_query(named("PublicTotalsForOrg")?, &unrestricted)
        .await
        .expect("a principal without row policy reads an unanchored event projection");
    assert_eq!(public_result.outcome.as_str(), "Found");
    let totals = public_result
        .fields
        .get("totals")
        .expect("public totals field");
    assert_eq!(totals.records.len(), 1);
    assert_eq!(totals.records[0].fields.get("org_id"), Some(&org));
    assert_eq!(
        totals.records[0].fields.get("value"),
        Some(&ApplicationValue::I64(7))
    );
    let mut ready_rows = None;
    for _ in 0..64 {
        let response = client
            .query_projection(raw(public_projection)?, &unrestricted)
            .await?;
        match response.result {
            Some(v1::query_projection_response::Result::Ready(ready)) => {
                ready_rows = Some(ready.data.map_or(0, |page| page.items.len()));
                break;
            }
            Some(
                v1::query_projection_response::Result::Degraded(_)
                | v1::query_projection_response::Result::WaitTimedOut(_),
            ) => {}
            other => panic!("unexpected projection response {other:?}"),
        }
    }
    assert_eq!(
        ready_rows,
        Some(1),
        "a principal without row policy reads the raw unanchored projection"
    );

    // A row-policy reader is refused every event projection on both paths.
    for (name, projection) in [
        ("PublicTotals", public_projection),
        ("Totals", totals_projection),
    ] {
        let error = client
            .query_projection(raw(projection)?, &reader)
            .await
            .expect_err("a row-policy reader must not receive a raw event projection");
        assert_eq!(
            error.public_error().map(|error| error.kind()),
            Some(PublicErrorKind::AuthorizationDenied),
            "{name}: expected an authorization refusal, got {error:?}"
        );
    }
    for query_name in ["PublicTotalsForOrg", "TotalsForOrg"] {
        let error = stable
            .execute_named_query(named(query_name)?, &reader)
            .await
            .expect_err("a row-policy reader must not receive an event aggregate");
        let riffdb_client_rust::ApplicationClientError::Client(
            riffdb_client_rust::ClientError::Application(error),
        ) = error
        else {
            panic!("{query_name}: expected application policy refusal, got {error:?}");
        };
        assert_eq!(
            error.code(),
            riffdb_errors::ApplicationErrorCode::AuthorizationDenied,
            "{query_name}"
        );
    }
    process.shutdown_cleanly()?;
    Ok(())
}

/// A contract whose `Document` rows are readable only by their owner, with a
/// read-only command and a mutating command that each read one `Document`
/// and return it in their declared outcome.
const COMMAND_READ_POLICY_SOURCE: &str = r#"
contract CommandReadPolicy version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field owner_id: uuid
    field secret: string<64>
  }
  entity Marker {
    key (org_id: uuid, marker_id: uuid)
    field seen: bool
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  aggregate Markers {
    root Marker
    partition_by org_id
    conflict_key (org_id, marker_id)
  }
  row policy Ownership on Document {
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
  }
  command CreateDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    input secret: string<64>
    idempotency_key request_key
    create Document(org_id, doc_id) as stored else Exists {}
    set stored.owner_id = owner_id
    set stored.secret = secret
    return Created {}
  }
  command PeekDocument {
    input org_id: uuid
    input doc_id: uuid
    read Document(org_id, doc_id) as doc else Missing {}
    return Peeked { document: doc }
  }
  command MarkDocumentSeen {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input marker_id: uuid
    idempotency_key request_key
    read Document(org_id, doc_id) as doc else Missing {}
    create Marker(org_id, marker_id) as marker else MarkerExists {}
    set marker.seen = true
    return Marked { document: doc }
  }
  command PeekMarker {
    input org_id: uuid
    input marker_id: uuid
    read Marker(org_id, marker_id) as marker else NoMarker {}
    return MarkerFound {}
  }
  entity Item {
    key (org_id: uuid, item_id: uuid)
    field owner_id: uuid
    field available: i64
    field listed: bool
    delete_policy no_inbound
  }
  aggregate Items {
    root Item
    partition_by org_id
    conflict_key (org_id, item_id)
  }
  row policy ItemAccess on Item {
    allow read when owner_id == principal.id || listed == true
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
    allow delete when owner_id == principal.id
  }
  command CreateItem {
    input request_key: string<128>
    input org_id: uuid
    input item_id: uuid
    input owner_id: uuid
    input available: i64
    input listed: bool
    idempotency_key request_key
    create Item(org_id, item_id) as item else ItemExists {}
    set item.owner_id = owner_id
    set item.available = available
    set item.listed = listed
    return ItemCreated {}
  }
  command PeekItem {
    input org_id: uuid
    input item_id: uuid
    read Item(org_id, item_id) as item else NoItem {}
    return ItemSeen { available: item.available }
  }
  command TakeItem {
    input request_key: string<128>
    input org_id: uuid
    input item_id: uuid
    input quantity: i64
    idempotency_key request_key
    mutate Item(org_id, item_id) as item else NoItem {}
    require in_stock: item.available >= quantity else OutOfStock { available: item.available }
    set item.available = item.available - quantity
    return Taken { available: item.available }
  }
  command BumpItem {
    input request_key: string<128>
    input org_id: uuid
    input item_id: uuid
    input quantity: i64
    idempotency_key request_key
    mutate Item(org_id, item_id) as item else NoItem {}
    set item.available = item.available + quantity
    return Taken { available: item.available }
  }
  command DropItem {
    input request_key: string<128>
    input org_id: uuid
    input item_id: uuid
    idempotency_key request_key
    delete Item(org_id, item_id) as item else NoItem {}
    return Dropped {}
  }
  command EnsureItem {
    input request_key: string<128>
    input org_id: uuid
    input item_id: uuid
    input owner_id: uuid
    idempotency_key request_key
    init_or_mutate Item(org_id, item_id) as item initialize {
      owner_id: owner_id,
      available: 0,
      listed: false,
    }
    return Ensured {}
  }
}
"#;
const COMMAND_READ_POLICY_OWNER: &str = "018f0000-0000-7000-8000-000000000201";
const COMMAND_READ_POLICY_OUTSIDER: &str = "018f0000-0000-7000-8000-000000000202";
const COMMAND_READ_POLICY_SECRET: &str = "owner-only-secret";

/// Issues one capability for `principal_id` that may invoke `commands`, with
/// one row-policy binding per `(entity, policy, operations)`, or no
/// row-policy grant at all when `policies` is `None`. Returns its metadata
/// and capability id.
async fn row_policy_capability(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    bundle: &riffdb_contract_ir::ContractBundle,
    principal_id: &str,
    commands: &[&str],
    policies: Option<Vec<(&str, &str, Vec<i32>)>>,
) -> TestResult<(CallMetadata, Vec<u8>)> {
    use v1::capability_permission::Permission;

    let lineage = bundle.lineage().as_str().to_owned();
    let role = vec![0x63; 32];
    let field_visibility = bundle
        .schema()
        .entities()
        .iter()
        .map(|entity| {
            let mut field_ids: Vec<u32> = entity
                .record()
                .fields()
                .iter()
                .map(|field| field.id().get())
                .collect();
            field_ids.sort_unstable();
            v1::EntityFieldVisibility {
                contract_lineage: lineage.clone(),
                entity_type_id: entity.id().get(),
                field_ids,
                secret_field_ids: vec![],
            }
        })
        .collect();
    // The wire grant is canonical: command permissions by stable id, then
    // the role identity.
    let mut command_ids = commands
        .iter()
        .map(|name| {
            bundle
                .commands()
                .iter()
                .find(|command| command.name() == *name)
                .expect("policy fixture command")
                .command_id()
                .get()
        })
        .collect::<Vec<_>>();
    command_ids.sort_unstable();
    let mut permissions = command_ids
        .into_iter()
        .map(|stable_id| {
            Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id,
            })
        })
        .collect::<Vec<_>>();
    if policies.is_some() {
        permissions.push(Permission::ApplicationRoleIdentity(role.clone()));
    }
    let row_policy = policies.map(|policies| v1::CapabilityRowPolicyGrant {
        application_role_hash: role,
        principal_facts: vec![],
        policies: {
            let mut bindings: Vec<v1::CapabilityRowPolicyBinding> = policies
                .into_iter()
                .map(
                    |(entity, policy, operations)| v1::CapabilityRowPolicyBinding {
                        contract_lineage: lineage.clone(),
                        policy_name: policy.to_owned(),
                        entity_type_id: bundle
                            .schema()
                            .entities()
                            .iter()
                            .find(|candidate| candidate.name() == entity)
                            .expect("policy fixture entity")
                            .id()
                            .get(),
                        operations,
                    },
                )
                .collect();
            // The wire grant is canonical: ordered by entity type id.
            bindings.sort_by_key(|binding| binding.entity_type_id);
            bindings
        },
    });
    let grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: permissions
            .into_iter()
            .map(|permission| v1::CapabilityPermission {
                permission: Some(permission),
            })
            .collect(),
        field_visibility,
        max_scan_rows: 100,
        row_policy,
        ..Default::default()
    };
    let capability_id = generate_capability_id()?.as_bytes().to_vec();
    let created = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id.clone(),
                principal_id: principal_id.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(grant),
                rotates_capability_id: None,
            },
            admin,
        )
        .await?;
    Ok((normal_capability_metadata(created)?, capability_id))
}

/// One booted command-row-policy contract (ADR-0424): `COMMAND_READ_POLICY_OWNER`
/// stores one `Document` it owns and the `Item` rows `HIDDEN_ITEM` (unlisted)
/// and `LISTED_ITEM` (listed, so anyone may read it but only its owner may
/// change it); `MISSING_ITEM` is never written.
struct CommandPolicyFixture {
    process: ServerProcess,
    client: RiffDbClient,
    admin: CallMetadata,
    bundle: riffdb_contract_ir::ContractBundle,
    stable: riffdb_client_rust::StableApplicationClient,
    owner: CallMetadata,
}

const POLICY_ORG: u8 = 0x61;
const HIDDEN_ITEM: u8 = 0x71;
const LISTED_ITEM: u8 = 0x72;
const MISSING_ITEM: u8 = 0x7f;
const ITEM_COMMANDS: [&str; 5] = ["PeekItem", "TakeItem", "BumpItem", "DropItem", "EnsureItem"];

fn policy_uuid(byte: u8) -> riffdb_client_rust::ApplicationValue {
    riffdb_client_rust::ApplicationValue::Uuid(riffdb_client_rust::ApplicationUuid::from_bytes(
        [byte; 16],
    ))
}

fn policy_text(value: &str) -> riffdb_client_rust::ApplicationValue {
    riffdb_client_rust::ApplicationValue::String(value.to_owned())
}

fn all_item_operations() -> Vec<i32> {
    vec![
        v1::CapabilityRowPolicyOperation::Read as i32,
        v1::CapabilityRowPolicyOperation::Create as i32,
        v1::CapabilityRowPolicyOperation::Update as i32,
        v1::CapabilityRowPolicyOperation::Delete as i32,
    ]
}

/// Executes one command through the stable application client (the SDK
/// driver over real gRPC).
async fn invoke_policy_command(
    stable: &mut riffdb_client_rust::StableApplicationClient,
    capability: &CallMetadata,
    name: &str,
    inputs: Vec<(&str, riffdb_client_rust::ApplicationValue)>,
) -> TestResult<
    Result<
        riffdb_client_rust::ApplicationCommandResult,
        riffdb_client_rust::ApplicationClientError,
    >,
> {
    use riffdb_client_rust::ApplicationCommand;
    Ok(stable
        .execute_command(
            ApplicationCommand::new(
                name,
                Some(1),
                inputs
                    .into_iter()
                    .map(|(field, value)| (field.to_owned(), value))
                    .collect(),
            )?,
            one_attempt(),
            capability,
        )
        .await)
}

impl CommandPolicyFixture {
    async fn boot(temporary: &TemporaryDirectory) -> TestResult<Self> {
        use riffdb_client_rust::{ApplicationUuid, ApplicationValue, StableApplicationClient};

        let (process, address, mut client, admin) =
            bootstrap_contract_process(temporary, COMMAND_READ_POLICY_SOURCE).await?;
        let bundle = compile_contract_source(COMMAND_READ_POLICY_SOURCE)?;
        let (owner, _) = row_policy_capability(
            &mut client,
            &admin,
            &bundle,
            COMMAND_READ_POLICY_OWNER,
            &[
                "CreateDocument",
                "PeekMarker",
                "CreateItem",
                "PeekItem",
                "TakeItem",
                "BumpItem",
                "DropItem",
                "EnsureItem",
            ],
            Some(vec![
                (
                    "Document",
                    "Ownership",
                    vec![
                        v1::CapabilityRowPolicyOperation::Read as i32,
                        v1::CapabilityRowPolicyOperation::Create as i32,
                    ],
                ),
                ("Item", "ItemAccess", all_item_operations()),
            ]),
        )
        .await?;
        let mut stable =
            StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
                .await?;
        let owner_id =
            ApplicationValue::Uuid(ApplicationUuid::from_text(COMMAND_READ_POLICY_OWNER)?);
        let created = invoke_policy_command(
            &mut stable,
            &owner,
            "CreateDocument",
            vec![
                ("request_key", policy_text("owner-document")),
                ("org_id", policy_uuid(POLICY_ORG)),
                ("doc_id", policy_uuid(0x62)),
                ("owner_id", owner_id.clone()),
                ("secret", policy_text(COMMAND_READ_POLICY_SECRET)),
            ],
        )
        .await??;
        assert_eq!(created.outcome.as_deref(), Some("Created"));
        for (item, listed) in [(HIDDEN_ITEM, false), (LISTED_ITEM, true)] {
            let created = invoke_policy_command(
                &mut stable,
                &owner,
                "CreateItem",
                vec![
                    ("request_key", policy_text(&format!("owner-item-{item}"))),
                    ("org_id", policy_uuid(POLICY_ORG)),
                    ("item_id", policy_uuid(item)),
                    ("owner_id", owner_id.clone()),
                    ("available", ApplicationValue::I64(5)),
                    ("listed", ApplicationValue::Bool(listed)),
                ],
            )
            .await??;
            assert_eq!(created.outcome.as_deref(), Some("ItemCreated"));
        }
        Ok(Self {
            process,
            client,
            admin,
            bundle,
            stable,
            owner,
        })
    }

    /// A capability for the outsider that may invoke `commands` with every
    /// `ItemAccess` operation and Read over `Document`.
    /// A capability that may read commit records and nothing else.
    async fn commit_reader(&mut self) -> TestResult<CallMetadata> {
        let created = self
            .client
            .create_capability(
                v1::CreateCapabilityRequest {
                    rotates_capability_id: None,
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: "command-policy-commit-reader".to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(v1::CapabilityGrant {
                        tenant_scope: Some(v1::TenantScope {
                            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                        }),
                        partition_scope: Some(v1::PartitionScope {
                            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                        }),
                        permissions: vec![v1::CapabilityPermission {
                            permission: Some(v1::capability_permission::Permission::ReadCommit(
                                v1::Unit {},
                            )),
                        }],
                        max_scan_rows: 100,
                        ..Default::default()
                    }),
                },
                &self.admin,
            )
            .await?;
        normal_capability_metadata(created)
    }

    async fn outsider(&mut self, commands: &[&str]) -> TestResult<CallMetadata> {
        row_policy_capability(
            &mut self.client,
            &self.admin,
            &self.bundle,
            COMMAND_READ_POLICY_OUTSIDER,
            commands,
            Some(vec![
                (
                    "Document",
                    "Ownership",
                    vec![v1::CapabilityRowPolicyOperation::Read as i32],
                ),
                ("Item", "ItemAccess", all_item_operations()),
            ]),
        )
        .await
        .map(|(metadata, _)| metadata)
    }

    async fn run(
        &mut self,
        capability: &CallMetadata,
        name: &str,
        inputs: Vec<(&str, riffdb_client_rust::ApplicationValue)>,
    ) -> TestResult<
        Result<
            riffdb_client_rust::ApplicationCommandResult,
            riffdb_client_rust::ApplicationClientError,
        >,
    > {
        invoke_policy_command(&mut self.stable, capability, name, inputs).await
    }

    /// The owner's view of one item's `available`, or `None` when absent.
    async fn owner_available(&mut self, item: u8) -> TestResult<Option<i64>> {
        let owner = self.owner.clone();
        let seen = self
            .run(
                &owner,
                "PeekItem",
                vec![
                    ("org_id", policy_uuid(POLICY_ORG)),
                    ("item_id", policy_uuid(item)),
                ],
            )
            .await??;
        Ok(match seen.outcome.as_deref() {
            Some("NoItem") => None,
            Some("ItemSeen") => Some(item_available(&seen)?),
            other => return Err(format!("unexpected owner peek outcome {other:?}").into()),
        })
    }

    async fn stored_outcome(
        &mut self,
        capability: &CallMetadata,
        command_name: &str,
        key: &str,
    ) -> TestResult<Option<v1::ExecuteCommandResponse>> {
        let response = self
            .client
            .get_outcome(
                v1::GetOutcomeRequest {
                    request_id: fresh_request_id_bytes()?,
                    contract_lineage: self.bundle.lineage().as_str().to_owned(),
                    command_name: command_name.to_owned(),
                    idempotency_key: key.to_owned(),
                    outcome_uri: None,
                },
                capability,
            )
            .await?;
        Ok(match response.result {
            Some(v1::get_outcome_response::Result::Found(found)) => Some(found),
            Some(v1::get_outcome_response::Result::NotFound(_)) | None => None,
        })
    }
}

fn item_available(result: &riffdb_client_rust::ApplicationCommandResult) -> TestResult<i64> {
    let Some(riffdb_client_rust::ApplicationValue::Record(fields)) = &result.outcome_value else {
        return Err(format!("outcome carries no record: {:?}", result.outcome_value).into());
    };
    match fields.get("available") {
        Some(riffdb_client_rust::ApplicationValue::I64(value)) => Ok(*value),
        other => Err(format!("outcome carries no available field: {other:?}").into()),
    }
}

/// The outcome name, its value and whether it replayed: everything a caller
/// can observe of one answered command.
fn observed_answer(
    result: &riffdb_client_rust::ApplicationCommandResult,
) -> (Option<String>, String, bool) {
    (
        result.outcome.clone(),
        format!("{:?}", result.outcome_value),
        result.replayed,
    )
}

fn assert_authorization_denied(
    result: Result<
        riffdb_client_rust::ApplicationCommandResult,
        riffdb_client_rust::ApplicationClientError,
    >,
    context: &str,
) {
    match result {
        Err(riffdb_client_rust::ApplicationClientError::Client(
            riffdb_client_rust::ClientError::Application(error),
        )) => assert_eq!(
            error.code(),
            riffdb_errors::ApplicationErrorCode::AuthorizationDenied,
            "{context}"
        ),
        other => panic!("{context}: expected AuthorizationDenied, got {other:?}"),
    }
}

/// A hidden row must be indistinguishable from absence: the command answers
/// `Missing`, and no field of the owner's row reaches the outsider.
fn assert_answered_missing(result: &riffdb_client_rust::ApplicationCommandResult, context: &str) {
    assert!(
        !format!("{:?}", result.outcome_value).contains(COMMAND_READ_POLICY_SECRET),
        "{context}: the outsider received the owner's hidden Document: {:?}",
        result.outcome_value
    );
    assert_eq!(
        result.outcome.as_deref(),
        Some("Missing"),
        "{context}: a hidden row must be indistinguishable from absence"
    );
}

/// RAP-007/RAP-011, OBL-0424-1: a principal whose row policy lets it read
/// only its own `Document` rows must not receive another owner's row
/// through a read-only command's `read` binding. Through a real riffdbd the
/// command takes the binding's absence outcome, exactly as for a missing key.
// req: RAP-007, RAP-008, RAP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_command_does_not_return_a_row_its_read_policy_hides() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let mut fixture = CommandPolicyFixture::boot(&temporary).await?;
    let outsider = fixture.outsider(&["PeekDocument"]).await?;
    let peek = |doc| {
        vec![
            ("org_id", policy_uuid(POLICY_ORG)),
            ("doc_id", policy_uuid(doc)),
        ]
    };
    let hidden = fixture.run(&outsider, "PeekDocument", peek(0x62)).await??;
    let missing = fixture.run(&outsider, "PeekDocument", peek(0x6f)).await??;
    fixture.process.shutdown_cleanly()?;
    assert_answered_missing(&hidden, "read-only read binding");
    assert_eq!(observed_answer(&hidden), observed_answer(&missing));
    Ok(())
}

/// RAP-007/RAP-011, OBL-0424-2: the same read policy holds for a `read`
/// binding inside a mutating command whose only write is to an unprotected
/// entity: `Missing` is returned and persisted, no `Marker` is written, and
/// a retry under the same key replays `Missing`.
// req: RAP-007, RAP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mutating_command_does_not_return_a_row_its_read_policy_hides() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let mut fixture = CommandPolicyFixture::boot(&temporary).await?;
    let outsider = fixture.outsider(&["MarkDocumentSeen"]).await?;
    let mark = vec![
        ("request_key", policy_text("outsider-mark")),
        ("org_id", policy_uuid(POLICY_ORG)),
        ("doc_id", policy_uuid(0x62)),
        ("marker_id", policy_uuid(0x64)),
    ];
    let marked = fixture
        .run(&outsider, "MarkDocumentSeen", mark.clone())
        .await??;
    let replayed = fixture.run(&outsider, "MarkDocumentSeen", mark).await??;
    let stored = fixture
        .stored_outcome(&outsider, "MarkDocumentSeen", "outsider-mark")
        .await?;
    let owner = fixture.owner.clone();
    let marker = fixture
        .run(
            &owner,
            "PeekMarker",
            vec![
                ("org_id", policy_uuid(POLICY_ORG)),
                ("marker_id", policy_uuid(0x64)),
            ],
        )
        .await??;
    // The commit record carries the provenance of the released outcome: the
    // outcome itself and the entities it mutated, here none.
    let sequence = marked
        .commit_sequence
        .ok_or("the absence outcome is committed")?;
    let reader = fixture.commit_reader().await?;
    let commit = fixture
        .client
        .get_commit(
            v1::GetCommitRequest {
                request_id: fresh_request_id_bytes()?,
                commit_sequence: sequence,
                observed_history_incarnation: None,
            },
            &reader,
        )
        .await?;
    fixture.process.shutdown_cleanly()?;
    let Some(v1::get_commit_response::Result::Found(commit)) = commit.result else {
        return Err("the absence outcome's commit is recorded".into());
    };
    let recorded = commit
        .outcome
        .as_ref()
        .ok_or("the commit records its outcome")?;
    assert_eq!(recorded.outcome_name, "Missing");
    assert!(
        commit.affected_entities.is_empty(),
        "provenance lists no mutated entity for the absence outcome"
    );
    assert!(commit.events.is_empty());
    assert!(!format!("{commit:?}").contains(COMMAND_READ_POLICY_SECRET));
    assert_answered_missing(&marked, "mutating command read binding");
    assert!(!marked.replayed);
    assert_answered_missing(&replayed, "replayed mutating command");
    assert!(replayed.replayed, "a retry under the same key replays");
    assert_eq!(marked.outcome_value, replayed.outcome_value);
    let stored = stored.expect("the masked outcome is persisted like any outcome");
    assert!(!format!("{stored:?}").contains(COMMAND_READ_POLICY_SECRET));
    assert_eq!(
        marker.outcome.as_deref(),
        Some("NoMarker"),
        "the absence outcome wrote no Marker"
    );
    Ok(())
}

/// RAP-007/RAP-011, OBL-0424-3: a `require ... else` that rejects after a
/// `mutate` binding of a hidden row, with the row's field in its outcome
/// (`OutOfStock { available: item.available }`), answers with the binding's
/// absence outcome instead; the owner gets the rejection with its value.
// req: RAP-007, RAP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejection_after_a_hidden_mutate_row_answers_as_absence() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let mut fixture = CommandPolicyFixture::boot(&temporary).await?;
    let outsider = fixture.outsider(&ITEM_COMMANDS).await?;
    let take = |key: &str, item| {
        vec![
            ("request_key", policy_text(key)),
            ("org_id", policy_uuid(POLICY_ORG)),
            ("item_id", policy_uuid(item)),
            ("quantity", riffdb_client_rust::ApplicationValue::I64(50)),
        ]
    };
    let hidden = fixture
        .run(&outsider, "TakeItem", take("outsider-take", HIDDEN_ITEM))
        .await??;
    let owner = fixture.owner.clone();
    let owned = fixture
        .run(&owner, "TakeItem", take("owner-take", HIDDEN_ITEM))
        .await??;
    let available = fixture.owner_available(HIDDEN_ITEM).await?;
    fixture.process.shutdown_cleanly()?;
    assert_eq!(hidden.outcome.as_deref(), Some("NoItem"));
    assert!(!format!("{:?}", hidden.outcome_value).contains('5'));
    assert_eq!(owned.outcome.as_deref(), Some("OutOfStock"));
    assert_eq!(item_available(&owned)?, 5);
    assert_eq!(available, Some(5), "neither rejection changed the row");
    Ok(())
}

/// RAP-007/RAP-011, OBL-0424-4: for read, mutate and delete bindings, and an
/// arithmetic fault after the binding, a hidden key and a missing key give
/// identical outcomes and replays; a readable row the principal may not
/// update is refused `AuthorizationDenied`; an `init_or_mutate` binding of a
/// hidden key is refused `AuthorizationDenied` with nothing persisted.
// req: RAP-007, RAP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hidden_row_and_an_absent_row_answer_identically() -> TestResult<()> {
    use riffdb_client_rust::ApplicationValue;

    let temporary = TemporaryDirectory::new()?;
    let mut fixture = CommandPolicyFixture::boot(&temporary).await?;
    let outsider = fixture.outsider(&ITEM_COMMANDS).await?;
    let keyed = |key: String, item: u8, extra: Vec<(&'static str, ApplicationValue)>| {
        let mut inputs = vec![
            ("request_key", policy_text(&key)),
            ("org_id", policy_uuid(POLICY_ORG)),
            ("item_id", policy_uuid(item)),
        ];
        inputs.extend(extra);
        inputs
    };
    let cases: [(&str, Vec<(&'static str, ApplicationValue)>); 3] = [
        ("TakeItem", vec![("quantity", ApplicationValue::I64(1))]),
        // i64::MAX overflows a present row's `available`: an arithmetic fault.
        (
            "BumpItem",
            vec![("quantity", ApplicationValue::I64(i64::MAX))],
        ),
        ("DropItem", vec![]),
    ];
    let mut answers = Vec::new();
    for (name, extra) in cases {
        let mut pair = Vec::new();
        for item in [HIDDEN_ITEM, MISSING_ITEM] {
            let key = format!("outsider-{name}-{item}");
            let first = fixture
                .run(&outsider, name, keyed(key.clone(), item, extra.clone()))
                .await??;
            let replay = fixture
                .run(&outsider, name, keyed(key, item, extra.clone()))
                .await??;
            pair.push((observed_answer(&first), observed_answer(&replay)));
        }
        answers.push((name, pair));
    }
    let peek = |item| {
        vec![
            ("org_id", policy_uuid(POLICY_ORG)),
            ("item_id", policy_uuid(item)),
        ]
    };
    let peek_hidden = fixture
        .run(&outsider, "PeekItem", peek(HIDDEN_ITEM))
        .await??;
    let peek_missing = fixture
        .run(&outsider, "PeekItem", peek(MISSING_ITEM))
        .await??;
    let readable = fixture
        .run(
            &outsider,
            "TakeItem",
            keyed(
                "outsider-take-listed".to_owned(),
                LISTED_ITEM,
                vec![("quantity", ApplicationValue::I64(1))],
            ),
        )
        .await?;
    let ensure_inputs = keyed(
        "outsider-ensure".to_owned(),
        HIDDEN_ITEM,
        vec![(
            "owner_id",
            ApplicationValue::Uuid(riffdb_client_rust::ApplicationUuid::from_text(
                COMMAND_READ_POLICY_OUTSIDER,
            )?),
        )],
    );
    let ensured = fixture.run(&outsider, "EnsureItem", ensure_inputs).await?;
    let ensure_stored = fixture
        .stored_outcome(&outsider, "EnsureItem", "outsider-ensure")
        .await?;
    let hidden_after = fixture.owner_available(HIDDEN_ITEM).await?;
    let listed_after = fixture.owner_available(LISTED_ITEM).await?;
    fixture.process.shutdown_cleanly()?;

    for (name, pair) in answers {
        let ((hidden_first, hidden_replay), (missing_first, missing_replay)) = (&pair[0], &pair[1]);
        assert_eq!(hidden_first.0.as_deref(), Some("NoItem"), "{name}");
        assert_eq!(hidden_first, missing_first, "{name}: first answers differ");
        assert_eq!(hidden_replay, missing_replay, "{name}: replays differ");
        assert!(hidden_replay.2, "{name}: the absence outcome replays");
    }
    assert_eq!(
        observed_answer(&peek_hidden),
        observed_answer(&peek_missing)
    );
    assert_eq!(peek_hidden.outcome.as_deref(), Some("NoItem"));
    assert_authorization_denied(readable, "a readable row the principal may not update");
    assert_authorization_denied(ensured, "init_or_mutate over a hidden row");
    assert!(ensure_stored.is_none(), "the refusal persisted nothing");
    assert_eq!(hidden_after, Some(5), "the hidden row is unchanged");
    assert_eq!(listed_after, Some(5), "the refused update changed nothing");
    Ok(())
}

/// RAP-007/RAP-011, OBL-0424-7: the owner commits an outcome carrying its
/// row; the outsider's outcome lookup under the same idempotency key finds
/// nothing, and the outsider reusing the key executes fresh under its own
/// policy and gets the absence outcome. The owner's own retry replays.
// req: RAP-007, RAP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_principal_cannot_obtain_a_stored_outcome_holding_a_protected_row() -> TestResult<()>
{
    let temporary = TemporaryDirectory::new()?;
    let mut fixture = CommandPolicyFixture::boot(&temporary).await?;
    let outsider = fixture.outsider(&ITEM_COMMANDS).await?;
    let take = vec![
        ("request_key", policy_text("shared-key")),
        ("org_id", policy_uuid(POLICY_ORG)),
        ("item_id", policy_uuid(HIDDEN_ITEM)),
        ("quantity", riffdb_client_rust::ApplicationValue::I64(2)),
    ];
    let owner = fixture.owner.clone();
    let owned = fixture.run(&owner, "TakeItem", take.clone()).await??;
    let looked_up = fixture
        .stored_outcome(&outsider, "TakeItem", "shared-key")
        .await?;
    let outsider_first = fixture.run(&outsider, "TakeItem", take.clone()).await??;
    let owner_replay = fixture.run(&owner, "TakeItem", take).await??;
    fixture.process.shutdown_cleanly()?;
    assert_eq!(owned.outcome.as_deref(), Some("Taken"));
    assert_eq!(item_available(&owned)?, 3);
    assert!(
        looked_up.is_none(),
        "another principal's lookup finds nothing"
    );
    assert_eq!(outsider_first.outcome.as_deref(), Some("NoItem"));
    assert!(!outsider_first.replayed, "another principal executes fresh");
    assert!(owner_replay.replayed);
    assert_eq!(owner_replay.outcome_value, owned.outcome_value);
    Ok(())
}

/// RAP-011, OBL-0424-8: a capability whose row-policy grant lacks an
/// operation a binding needs, or that has no row-policy grant, is refused
/// `AuthorizationDenied` whether the row is present, hidden or missing, and a
/// revoked capability is refused the same way.
// req: RAP-007, RAP-011
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capability_without_the_binding_operation_is_refused_before_any_read() -> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let mut fixture = CommandPolicyFixture::boot(&temporary).await?;
    let (read_only, _) = row_policy_capability(
        &mut fixture.client,
        &fixture.admin,
        &fixture.bundle,
        COMMAND_READ_POLICY_OWNER,
        &["TakeItem", "PeekItem"],
        Some(vec![(
            "Item",
            "ItemAccess",
            vec![v1::CapabilityRowPolicyOperation::Read as i32],
        )]),
    )
    .await?;
    let (no_grant, _) = row_policy_capability(
        &mut fixture.client,
        &fixture.admin,
        &fixture.bundle,
        COMMAND_READ_POLICY_OWNER,
        &["TakeItem", "PeekItem"],
        None,
    )
    .await?;
    let (revoked, revoked_id) = row_policy_capability(
        &mut fixture.client,
        &fixture.admin,
        &fixture.bundle,
        COMMAND_READ_POLICY_OWNER,
        &["TakeItem", "PeekItem"],
        Some(vec![("Item", "ItemAccess", all_item_operations())]),
    )
    .await?;
    let admin = fixture.admin.clone();
    fixture
        .client
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                capability_id: revoked_id,
                reason: v1::RevocationReason::PolicyChange as i32,
            },
            &admin,
        )
        .await?;
    let mut refusals = Vec::new();
    for item in [LISTED_ITEM, HIDDEN_ITEM, MISSING_ITEM] {
        let take = vec![
            ("request_key", policy_text(&format!("uncovered-{item}"))),
            ("org_id", policy_uuid(POLICY_ORG)),
            ("item_id", policy_uuid(item)),
            ("quantity", riffdb_client_rust::ApplicationValue::I64(1)),
        ];
        let peek = vec![
            ("org_id", policy_uuid(POLICY_ORG)),
            ("item_id", policy_uuid(item)),
        ];
        refusals.push((
            format!("Update missing from the grant, item {item}"),
            fixture.run(&read_only, "TakeItem", take.clone()).await?,
        ));
        refusals.push((
            format!("no row-policy grant, mutate, item {item}"),
            fixture.run(&no_grant, "TakeItem", take.clone()).await?,
        ));
        refusals.push((
            format!("no row-policy grant, read-only, item {item}"),
            fixture.run(&no_grant, "PeekItem", peek.clone()).await?,
        ));
        refusals.push((
            format!("revoked capability, item {item}"),
            fixture.run(&revoked, "TakeItem", take).await?,
        ));
    }
    let available = fixture.owner_available(LISTED_ITEM).await?;
    fixture.process.shutdown_cleanly()?;
    for (context, result) in refusals {
        assert_authorization_denied(result, &context);
    }
    assert_eq!(available, Some(5), "no refused command changed the row");
    Ok(())
}

// req: SEC-001, EVT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_protected_consumer_isolates_progress_and_retirement_by_principal() -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationUuid, ApplicationValue, StableApplicationClient,
    };
    use std::collections::BTreeMap;
    use v1::capability_permission::Permission;

    const SOURCE: &str = r#"
contract ProtectedConsumer version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field owner_id: uuid
  }
  event Added {
    partition_by (org_id)
    policy_anchor current Document(org_id: org_id, doc_id: doc_id)
    org_id: uuid
    doc_id: uuid
    amount: i64
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  row policy Ownership on Document {
    allow read when owner_id == principal.id
    allow create when true
  }
  command CreateDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    idempotency_key request_key
    create Document(org_id, doc_id) as stored else Exists {}
    set stored.owner_id = owner_id
    emit Added { org_id: org_id, doc_id: doc_id, amount: 7 }
    return Created {}
  }
}
"#;
    const REACTIVE: &str = r#"
reactive DocumentActivity version 1 {
  stream DocumentAdded($org_id: Document.org_id) {
    partition (org_id = $org_id);
    event Added select (org_id, doc_id, amount);
  }
}
"#;
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, mut client, admin) =
        bootstrap_contract_process(&temporary, SOURCE).await?;
    let bundle = compile_contract_source(SOURCE)?;
    let lineage = bundle.lineage().as_str().to_owned();
    let entity = &bundle.schema().entities()[0];
    let create_command = bundle
        .commands()
        .iter()
        .find(|command| command.name() == "CreateDocument")
        .expect("CreateDocument command");
    let reactive = client
        .deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                source: REACTIVE.to_owned(),
                query_module_hashes: Vec::new(),
            },
            &admin,
        )
        .await?;
    let module_hash = reactive
        .module
        .expect("deployed reactive module")
        .module_hash;
    let mut field_ids: Vec<u32> = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect();
    field_ids.sort_unstable();
    let org_bytes = [0x31; 16];
    let org = ApplicationValue::Uuid(ApplicationUuid::from_bytes(org_bytes));
    let owner_id = "018f0000-0000-7000-8000-000000000103";
    let other_id = "018f0000-0000-7000-8000-000000000104";
    let owner = ApplicationValue::Uuid(ApplicationUuid::from_text(owner_id)?);

    let writer_role = vec![0x60; 32];
    let writer_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: [
            Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: create_command.command_id().get(),
            }),
            Permission::ApplicationRoleIdentity(writer_role.clone()),
        ]
        .into_iter()
        .map(|permission| v1::CapabilityPermission {
            permission: Some(permission),
        })
        .collect(),
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: lineage.clone(),
            entity_type_id: entity.id().get(),
            field_ids: field_ids.clone(),
            secret_field_ids: vec![],
        }],
        max_scan_rows: 100,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: writer_role,
            principal_facts: vec![],
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: lineage.clone(),
                policy_name: "Ownership".to_owned(),
                entity_type_id: entity.id().get(),
                operations: vec![v1::CapabilityRowPolicyOperation::Create as i32],
            }],
        }),
        ..Default::default()
    };
    let writer = normal_capability_metadata(
        client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: owner_id.to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(writer_grant),
                    rotates_capability_id: None,
                },
                &admin,
            )
            .await?,
    )?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let written = stable
        .execute_command(
            ApplicationCommand::new(
                "CreateDocument",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".into(),
                        ApplicationValue::String("owner-doc".into()),
                    ),
                    ("org_id".into(), org),
                    (
                        "doc_id".into(),
                        ApplicationValue::Uuid(ApplicationUuid::from_bytes([0x52; 16])),
                    ),
                    ("owner_id".into(), owner),
                ]),
            )?,
            one_attempt(),
            &writer,
        )
        .await?;
    assert_eq!(written.outcome.as_deref(), Some("Created"));

    let consumer_role = vec![0x61; 32];
    let consumer_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: [
            Permission::ApplicationRoleIdentity(consumer_role.clone()),
            Permission::ConsumeEventStream(v1::ReactiveOperationPermission {
                contract_lineage: lineage.clone(),
                reactive_module_hash: module_hash.clone(),
                operation_name: "DocumentAdded".to_owned(),
            }),
            Permission::SeekEventStreamConsumer(v1::ReactiveOperationPermission {
                contract_lineage: lineage.clone(),
                reactive_module_hash: module_hash.clone(),
                operation_name: "DocumentAdded".to_owned(),
            }),
        ]
        .into_iter()
        .map(|permission| v1::CapabilityPermission {
            permission: Some(permission),
        })
        .collect(),
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: lineage.clone(),
            entity_type_id: entity.id().get(),
            field_ids,
            secret_field_ids: vec![],
        }],
        max_scan_rows: 100,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: consumer_role,
            principal_facts: vec![],
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: lineage,
                policy_name: "Ownership".to_owned(),
                entity_type_id: entity.id().get(),
                operations: vec![v1::CapabilityRowPolicyOperation::Read as i32],
            }],
        }),
        ..Default::default()
    };
    let other_consumer = normal_capability_metadata(
        client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: other_id.to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(consumer_grant.clone()),
                    rotates_capability_id: None,
                },
                &admin,
            )
            .await?,
    )?;
    let owner_consumer = normal_capability_metadata(
        client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: fresh_request_id_bytes()?,
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.as_bytes().to_vec(),
                    principal_id: owner_id.to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(consumer_grant),
                    rotates_capability_id: None,
                },
                &admin,
            )
            .await?,
    )?;

    let selection = || v1::EventConsumerSelection {
        reactive_module_hash: module_hash.clone(),
        operation_name: "DocumentAdded".to_owned(),
        parameters: vec![v1::EventConsumerParameter {
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(org_bytes.to_vec())),
            }),
        }],
        consumer_name: "shared-worker".to_owned(),
    };
    let pull = || -> TestResult<v1::ConsumeEventStreamRequest> {
        Ok(v1::ConsumeEventStreamRequest {
            request_id: fresh_request_id_bytes()?,
            selection: Some(selection()),
            batch_limit: 4,
            in_flight_limit: 4,
            lease_seconds: 30,
            maximum_wait_nanos: 0,
            progress_cursor: Vec::new(),
        })
    };

    // Principal A pulls first; owner's event is hidden from A.
    let other_pull = client
        .consume_event_stream(pull()?, &other_consumer)
        .await?;
    assert!(
        other_pull.events.is_empty(),
        "non-owner must not receive hidden event"
    );

    // Principal B (the owner) pulls with the same consumer name and must still
    // receive its own event rather than seeing A's hidden acknowledgement.
    let owner_pull = client
        .consume_event_stream(pull()?, &owner_consumer)
        .await?;
    assert_eq!(
        owner_pull.events.len(),
        1,
        "owner must still receive its event after another principal pulled the same consumer name: {owner_pull:?}"
    );

    // Principal A retiring "shared-worker" must not retire Principal B's consumer.
    let _ = client
        .retire_event_stream_consumer(
            v1::RetireEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(selection()),
            },
            &other_consumer,
        )
        .await?;
    let owner_status = client
        .get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(selection()),
            },
            &owner_consumer,
        )
        .await?;
    assert!(
        matches!(
            owner_status.result,
            Some(v1::get_event_stream_consumer_status_response::Result::Protected(_))
        ),
        "other principal's retire must not delete owner's durable consumer: {owner_status:?}"
    );

    // Restart the daemon and verify the V2 principal-scoped consumer survives recovery.
    process.shutdown_cleanly()?;
    let mut restarted = ServerProcess::spawn(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    let restarted_address = restarted.wait_for_ready_address()?;
    let mut restarted_client = connect(restarted_address).await?;
    let restarted_status = restarted_client
        .get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(selection()),
            },
            &owner_consumer,
        )
        .await?;
    assert!(
        matches!(
            restarted_status.result,
            Some(v1::get_event_stream_consumer_status_response::Result::Protected(_))
        ),
        "principal-scoped consumer state must survive daemon restart: {restarted_status:?}"
    );
    restarted.shutdown_cleanly()?;
    Ok(())
}

// req: TXN-001, TXN-042, ID-002
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restrict_delete_checks_the_referencing_aggregate_and_replays_its_refusal() -> TestResult<()>
{
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationUuid, ApplicationValue, StableApplicationClient,
    };
    use std::collections::BTreeMap;

    let temporary = TemporaryDirectory::new()?;
    let source = include_str!("../../docs/evaluations/wp-722/runs/fleet/contract.riff");
    let (mut process, address, _, root) = bootstrap_contract_process(&temporary, source).await?;
    let mut client =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    let fleet = ApplicationValue::Uuid(ApplicationUuid::from_text(
        "018f0000-0000-7000-8000-000000000101",
    )?);
    let vehicle = ApplicationValue::Uuid(ApplicationUuid::from_text(
        "018f0000-0000-7000-8000-000000000102",
    )?);
    let work_order = ApplicationValue::Uuid(ApplicationUuid::from_text(
        "018f0000-0000-7000-8000-000000000103",
    )?);
    let create_vehicle = |key: &str| {
        ApplicationCommand::new(
            "CreateVehicle",
            Some(1),
            BTreeMap::from([
                ("request_key".into(), ApplicationValue::String(key.into())),
                ("fleet_id".into(), fleet.clone()),
                ("vehicle_id".into(), vehicle.clone()),
                (
                    "label".into(),
                    ApplicationValue::String("service vehicle".into()),
                ),
            ]),
        )
    };
    let create_work = ApplicationCommand::new(
        "CreateWorkOrder",
        Some(1),
        BTreeMap::from([
            (
                "request_key".into(),
                ApplicationValue::String("work-order".into()),
            ),
            ("fleet_id".into(), fleet.clone()),
            ("vehicle_id".into(), vehicle.clone()),
            ("work_order_id".into(), work_order),
            (
                "summary".into(),
                ApplicationValue::String("inspection".into()),
            ),
        ]),
    )?;
    for command in [create_vehicle("first-vehicle")?, create_work] {
        let created = client
            .execute_command(command, one_attempt(), &root)
            .await?;
        assert_eq!(created.outcome.as_deref(), Some("Created"));
    }
    let delete = ApplicationCommand::new(
        "DeleteVehicles",
        Some(1),
        BTreeMap::from([
            (
                "request_key".into(),
                ApplicationValue::String("delete-vehicle".into()),
            ),
            ("fleet_id".into(), fleet.clone()),
            (
                "vehicle_ids".into(),
                ApplicationValue::List(vec![vehicle.clone()]),
            ),
        ]),
    )?;
    let blocked = client
        .execute_command(delete.clone(), one_attempt(), &root)
        .await?;
    assert_eq!(blocked.outcome.as_deref(), Some("VehicleHasWorkOrders"));
    let replayed = client.execute_command(delete, one_attempt(), &root).await?;
    assert!(replayed.replayed);
    assert_eq!(replayed.outcome, blocked.outcome);
    assert_eq!(replayed.commit_sequence, blocked.commit_sequence);
    let still_present = client
        .execute_command(create_vehicle("second-vehicle")?, one_attempt(), &root)
        .await?;
    assert_eq!(still_present.outcome.as_deref(), Some("VehicleExists"));
    process.shutdown_cleanly()?;
    Ok(())
}

// req: SEC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capability_delegate_cannot_widen_row_or_vector_authority() -> TestResult<()> {
    use v1::capability_permission::Permission;

    const SOURCE: &str = r#"
contract ScopedDelegation version 1 {
  entity Document {
    key (owner_id: uuid, doc_id: uuid)
    field classification: string<32>
    vector_field embedding(4, cosine, (classification), staleness_slo 60)
  }
  aggregate Documents {
    root Document
    partition_by owner_id
    conflict_key (owner_id, doc_id)
  }
  principal fact denied: list<string<32>, 8>
  row policy Ownership on Document {
    allow read when owner_id == principal.id && !(classification in principal.fact.denied)
  }
}
"#;
    let temporary = TemporaryDirectory::new()?;
    let (mut process, _, mut client, admin) =
        bootstrap_contract_process(&temporary, SOURCE).await?;
    let bundle = compile_contract_source(SOURCE)?;
    let entity = bundle.schema().entities().first().unwrap();
    let role_hash = vec![0x61; 32];
    let lineage = bundle.lineage().as_str().to_owned();
    let principal = "018f0000-0000-7000-8000-000000000101";
    let base = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: [
            Permission::ReadHealth(v1::Unit {}),
            Permission::CreateCapability(v1::Unit {}),
            Permission::ApplicationRoleIdentity(role_hash.clone()),
            Permission::InspectVectorState(v1::Unit {}),
        ]
        .into_iter()
        .map(|permission| v1::CapabilityPermission {
            permission: Some(permission),
        })
        .collect(),
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: lineage.clone(),
            entity_type_id: entity.id().get(),
            field_ids: entity
                .record()
                .fields()
                .iter()
                .map(|field| field.id().get())
                .collect(),
            secret_field_ids: vec![],
        }],
        max_scan_rows: 100,
        ..Default::default()
    };
    let policy = |classifications: &[&str]| v1::CapabilityRowPolicyGrant {
        application_role_hash: role_hash.clone(),
        principal_facts: vec![v1::CapabilityPrincipalFact {
            name: "denied".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::ListValue(v1::ValueList {
                    values: classifications
                        .iter()
                        .map(|classification| v1::Value {
                            kind: Some(v1::value::Kind::StringValue((*classification).to_owned())),
                        })
                        .collect(),
                })),
            }),
        }],
        policies: vec![v1::CapabilityRowPolicyBinding {
            contract_lineage: lineage.clone(),
            policy_name: "Ownership".to_owned(),
            entity_type_id: entity.id().get(),
            operations: vec![v1::CapabilityRowPolicyOperation::Read as i32],
        }],
    };
    let create = |principal_id: &str, actor_kind: v1::ActorKind, lifetime, grant| {
        Ok::<_, Box<dyn Error + Send + Sync>>(v1::CreateCapabilityRequest {
            request_id: fresh_request_id_bytes()?,
            mode: v1::CapabilityCreateMode::Normal as i32,
            capability_id: generate_capability_id()?.as_bytes().to_vec(),
            principal_id: principal_id.to_owned(),
            actor_kind: actor_kind as i32,
            requested_lifetime_seconds: lifetime,
            audiences: vec![AUDIENCE.to_owned()],
            grant: Some(grant),
            rotates_capability_id: None,
        })
    };
    let mut scoped = base.clone();
    scoped.row_policy = Some(policy(&["private", "secret"]));
    let parent = client
        .create_capability(
            create(principal, v1::ActorKind::Service, 3600, scoped.clone())?,
            &admin,
        )
        .await?;
    let parent = normal_capability_metadata(parent)?;
    let mut changed_facts = scoped.clone();
    changed_facts.row_policy = Some(policy(&["private"]));
    let mut added_vector = scoped.clone();
    added_vector.vector_inspection = Some(v1::CapabilityVectorInspectionGrant {
        application_role_hash: role_hash,
        targets: vec![v1::CapabilityVectorInspectionTarget {
            contract_lineage: lineage,
            entity_type_id: entity.id().get(),
            field_id: entity
                .record()
                .fields()
                .iter()
                .find(|field| field.name() == "embedding")
                .unwrap()
                .id()
                .get(),
            allow_counts: false,
        }],
    });
    let mut widened = Vec::new();
    for (case, principal_id, actor_kind, grant) in [
        ("dropped policy", principal, v1::ActorKind::Service, base),
        (
            "changed principal",
            "018f0000-0000-7000-8000-000000000102",
            v1::ActorKind::Service,
            scoped.clone(),
        ),
        (
            "changed actor kind",
            principal,
            v1::ActorKind::Human,
            scoped.clone(),
        ),
        (
            "removed deny-list member",
            principal,
            v1::ActorKind::Service,
            changed_facts,
        ),
        (
            "added vector inspection",
            principal,
            v1::ActorKind::Service,
            added_vector,
        ),
    ] {
        match client
            .create_capability(create(principal_id, actor_kind, 60, grant)?, &parent)
            .await
        {
            Ok(_) => widened.push(case),
            Err(error) => assert_eq!(
                error.public_error().map(|error| error.kind()),
                Some(PublicErrorKind::AuthorizationDenied),
                "{case} must give an authority refusal, got {error:?}"
            ),
        }
    }
    assert!(
        widened.is_empty(),
        "delegation widened authority for {widened:?}"
    );
    let narrower = client
        .create_capability(
            create(principal, v1::ActorKind::Service, 60, scoped)?,
            &parent,
        )
        .await?;
    assert!(matches!(
        narrower.result,
        Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(v1::normal_create_capability_result::Result::Created(_)),
            }
        ))
    ));
    process.shutdown_cleanly()?;
    Ok(())
}

/// A contract whose projected vector field tolerates one stale entity per
/// organization, under an owner-only read policy.
const VECTOR_POLICY_SOURCE: &str = r#"
contract VectorPolicyFreshness version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field owner_id: uuid
    field title: string<64>
    vector_field embedding(4, cosine, (title), staleness_slo 1,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
  row policy OwnerOnly on Document {
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }
  command CreateEmbeddedDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input owner_id: uuid
    input title: string<64>
    input embedding: vector<4>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_key
    create Document(org_id, doc_id) as document else Exists {}
    set document.owner_id = owner_id
    set document.title = title
    embed document.embedding = embedding
      from (submitted_model, submitted_version)
    return Created {}
  }
  command RetitleDocument {
    input request_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input title: string<64>
    idempotency_key request_key
    mutate Document(org_id, doc_id) as document else Missing {}
    overwrite document.title = title
    return Retitled {}
  }
}
"#;

const VECTOR_POLICY_QUERY: &str = r#"
query SimilarDocuments(
    $org_id: Document.org_id,
    $query_vector: Document.embedding,
    $k: Limit<16>,
) {
    source projected Document.embedding
    freshness causal inherit_session_commit true max_wait_ms 2000

    many documents from Document
        where org_id == $org_id
        nearest(embedding, $query_vector, $k)

    return Found {
        documents: documents {
            org_id
            doc_id
        }
    }

    outcomes Found
}
"#;

const VECTOR_POLICY_ORGANIZATION: [u8; 16] = [0x71; 16];
const VECTOR_POLICY_ALICE: &str = "018f0000-0000-7000-8000-000000000201";
const VECTOR_POLICY_BOB: &str = "018f0000-0000-7000-8000-000000000202";

/// One row-policy principal of `VECTOR_POLICY_SOURCE` that may create its own
/// documents and run the projected nearest query.
async fn vector_policy_principal(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    module_hash: [u8; 32],
    principal: &str,
) -> TestResult<CallMetadata> {
    use v1::capability_permission::Permission;

    let bundle = compile_contract_source(VECTOR_POLICY_SOURCE)?;
    let lineage = bundle.lineage().as_str().to_owned();
    let entity = &bundle.schema().entities()[0];
    let role = vec![0x72; 32];
    let mut field_ids: Vec<u32> = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect();
    field_ids.sort_unstable();
    let grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: bundle
            .commands()
            .iter()
            .map(|command| {
                Permission::InvokeCommand(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: command.command_id().get(),
                })
            })
            .chain([
                Permission::ReadEntity(v1::LineageScopedStableId {
                    contract_lineage: lineage.clone(),
                    stable_id: entity.id().get(),
                }),
                Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                    contract_lineage: lineage.clone(),
                    query_module_hash: module_hash.to_vec(),
                    query_name: "SimilarDocuments".to_owned(),
                }),
                Permission::ApplicationRoleIdentity(role.clone()),
            ])
            .map(|permission| v1::CapabilityPermission {
                permission: Some(permission),
            })
            .collect(),
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: lineage.clone(),
            entity_type_id: entity.id().get(),
            field_ids,
            secret_field_ids: vec![],
        }],
        max_scan_rows: 1000,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: role,
            principal_facts: vec![],
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: lineage,
                policy_name: "OwnerOnly".to_owned(),
                entity_type_id: entity.id().get(),
                operations: vec![
                    v1::CapabilityRowPolicyOperation::Read as i32,
                    v1::CapabilityRowPolicyOperation::Create as i32,
                    v1::CapabilityRowPolicyOperation::Update as i32,
                ],
            }],
        }),
        ..Default::default()
    };
    let created = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: principal.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(grant),
                rotates_capability_id: None,
            },
            admin,
        )
        .await?;
    normal_capability_metadata(created)
}

/// A `VECTOR_POLICY_SOURCE` principal whose row-policy grant binds
/// `OwnerOnly` for create and update but not read, and which may run the
/// projected nearest query and inspect the vector field's state.
async fn vector_policy_principal_without_read_binding(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    module_hash: [u8; 32],
) -> TestResult<CallMetadata> {
    use v1::capability_permission::Permission;

    let bundle = compile_contract_source(VECTOR_POLICY_SOURCE)?;
    let lineage = bundle.lineage().as_str().to_owned();
    let entity = &bundle.schema().entities()[0];
    let role = vec![0x73; 32];
    let mut field_ids: Vec<u32> = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id().get())
        .collect();
    field_ids.sort_unstable();
    let embedding = entity
        .record()
        .fields()
        .iter()
        .find(|field| field.name() == "embedding")
        .ok_or_else(|| test_failure("embedding field"))?
        .id()
        .get();
    let grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: [
            Permission::ReadEntity(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: entity.id().get(),
            }),
            Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                contract_lineage: lineage.clone(),
                query_module_hash: module_hash.to_vec(),
                query_name: "SimilarDocuments".to_owned(),
            }),
            Permission::ApplicationRoleIdentity(role.clone()),
            Permission::InspectVectorState(v1::Unit {}),
        ]
        .into_iter()
        .map(|permission| v1::CapabilityPermission {
            permission: Some(permission),
        })
        .collect(),
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: lineage.clone(),
            entity_type_id: entity.id().get(),
            field_ids,
            secret_field_ids: vec![],
        }],
        max_scan_rows: 1000,
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: role.clone(),
            principal_facts: vec![],
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: lineage.clone(),
                policy_name: "OwnerOnly".to_owned(),
                entity_type_id: entity.id().get(),
                operations: vec![
                    v1::CapabilityRowPolicyOperation::Create as i32,
                    v1::CapabilityRowPolicyOperation::Update as i32,
                ],
            }],
        }),
        vector_inspection: Some(v1::CapabilityVectorInspectionGrant {
            application_role_hash: role,
            targets: vec![v1::CapabilityVectorInspectionTarget {
                contract_lineage: lineage,
                entity_type_id: entity.id().get(),
                field_id: embedding,
                allow_counts: false,
            }],
        }),
        ..Default::default()
    };
    let created = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: VECTOR_POLICY_ALICE.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(grant),
                rotates_capability_id: None,
            },
            admin,
        )
        .await?;
    normal_capability_metadata(created)
}

/// Runs `command` of `VECTOR_POLICY_SOURCE` on document `document` with
/// `extra` input and returns its commit.
async fn vector_policy_command(
    stable: &mut riffdb_client_rust::StableApplicationClient,
    caller: &CallMetadata,
    command: &str,
    document: u8,
    extra: Vec<(&str, riffdb_client_rust::ApplicationValue)>,
) -> TestResult<u64> {
    use riffdb_client_rust::{ApplicationCommand, ApplicationUuid, ApplicationValue};
    use std::collections::BTreeMap;

    let mut input = BTreeMap::from([
        (
            "request_key".to_owned(),
            ApplicationValue::String(format!("vector-policy-{command}-{document}")),
        ),
        (
            "org_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes(VECTOR_POLICY_ORGANIZATION)),
        ),
        (
            "doc_id".to_owned(),
            ApplicationValue::Uuid(ApplicationUuid::from_bytes([document; 16])),
        ),
    ]);
    input.extend(
        extra
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value)),
    );
    let written = stable
        .execute_command(
            ApplicationCommand::new(command, Some(1), input)?,
            one_attempt(),
            caller,
        )
        .await?;
    assert!(
        matches!(written.outcome.as_deref(), Some("Created" | "Retitled")),
        "{command}: {:?}",
        written.outcome
    );
    written
        .commit_sequence
        .ok_or_else(|| test_failure("a document write omitted its commit"))
}

/// Creates embedded document `document` owned by `principal`.
async fn vector_policy_create(
    stable: &mut riffdb_client_rust::StableApplicationClient,
    caller: &CallMetadata,
    principal: &str,
    document: u8,
    components: [f32; 4],
) -> TestResult<u64> {
    use riffdb_client_rust::{ApplicationUuid, ApplicationValue, CanonicalVector};

    vector_policy_command(
        stable,
        caller,
        "CreateEmbeddedDocument",
        document,
        vec![
            (
                "owner_id",
                ApplicationValue::Uuid(ApplicationUuid::from_text(principal)?),
            ),
            (
                "title",
                ApplicationValue::String(format!("document {document}")),
            ),
            (
                "embedding",
                ApplicationValue::Vector(CanonicalVector::new(components.to_vec())?),
            ),
            (
                "submitted_model",
                ApplicationValue::String("embed-v1".to_owned()),
            ),
            (
                "submitted_version",
                ApplicationValue::String("2026-08-21".to_owned()),
            ),
        ],
    )
    .await
}

/// Writes a source field of `document` after its embedding, leaving it stale.
async fn vector_policy_retitle(
    stable: &mut riffdb_client_rust::StableApplicationClient,
    caller: &CallMetadata,
    document: u8,
) -> TestResult<u64> {
    vector_policy_command(
        stable,
        caller,
        "RetitleDocument",
        document,
        vec![(
            "title",
            riffdb_client_rust::ApplicationValue::String(format!("retitled {document}")),
        )],
    )
    .await
}

/// One causal nearest read of the shared organization, with no client retry.
async fn vector_policy_nearest(
    stable: &mut riffdb_client_rust::StableApplicationClient,
    caller: &CallMetadata,
    module_hash: [u8; 32],
    token: u64,
) -> Result<Vec<[u8; 16]>, Option<riffdb_errors::ApplicationErrorCode>> {
    use riffdb_client_rust::{
        ApplicationContract, ApplicationUuid, ApplicationValue, CanonicalVector, NamedQuery,
        QueryOptions,
    };
    use std::collections::BTreeMap;

    let query = NamedQuery::new(
        ApplicationContract::Active,
        "SimilarDocuments",
        Some(module_hash),
        BTreeMap::from([
            (
                "org_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(VECTOR_POLICY_ORGANIZATION)),
            ),
            (
                "query_vector".into(),
                ApplicationValue::Vector(
                    CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.0]).expect("query vector"),
                ),
            ),
            ("k".into(), ApplicationValue::U64(16)),
        ]),
        None,
    )
    .expect("nearest query")
    .with_options(
        QueryOptions::new()
            .read_after_commit(token)
            .with_maximum_attempts(one_attempt()),
    )
    .expect("query options");
    let result = stable
        .execute_named_query(query, caller)
        .await
        .map_err(|error| error.semantic_error().map(|semantic| semantic.code()))?;
    Ok(result.fields["documents"]
        .records
        .iter()
        .map(|row| match row.fields.get("doc_id") {
            Some(ApplicationValue::Uuid(document)) => *document.as_bytes(),
            other => panic!("unexpected document id {other:?}"),
        })
        .collect())
}

/// RAP-006/RAP-007 over the real daemon: a row-policy principal's projected
/// nearest read is gated on the embedding staleness of the rows it may see.
/// A capability whose row-policy grant has no read binding for a protected
/// entity is refused by policy: the projected nearest query and the vector
/// state inspection both answer an authorization refusal, the same answer
/// as for any other missing permission, never an internal defect.
// req: RAP-005, RAP-006, RAP-013
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_capability_without_a_read_binding_is_refused_by_policy_not_an_internal_defect()
-> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationContract, ApplicationUuid, ApplicationValue, StableApplicationClient,
        VectorStateInspection, VectorStateInspectionKind,
    };
    use riffdb_errors::ApplicationErrorCode;

    let temporary = TemporaryDirectory::new()?;
    let (mut process, _, mut client, admin) =
        bootstrap_contract_process(&temporary, VECTOR_POLICY_SOURCE).await?;
    let bundle = compile_contract_source(VECTOR_POLICY_SOURCE)?;
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: bundle.lineage().as_str().to_owned(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "vector_policy".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "SimilarDocuments".into(),
                    source: VECTOR_POLICY_QUERY.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await?;
    let module_hash: [u8; 32] = module
        .module
        .ok_or_else(|| test_failure("module descriptor"))?
        .module_hash
        .try_into()
        .map_err(|_| test_failure("module hash width"))?;
    let alice =
        vector_policy_principal(&mut client, &admin, module_hash, VECTOR_POLICY_ALICE).await?;
    let unbound =
        vector_policy_principal_without_read_binding(&mut client, &admin, module_hash).await?;

    // Columnar source admission is startup-fixed: restart so the vector
    // projection source is admitted before any read.
    drop(client);
    process.shutdown_cleanly()?;
    let mut process = ServerProcess::spawn(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    let address = process.wait_for_ready_address()?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;

    let commit = vector_policy_create(
        &mut stable,
        &alice,
        VECTOR_POLICY_ALICE,
        0x01,
        [1.0, 0.0, 0.0, 0.0],
    )
    .await?;
    // The same principal holding a read binding reads its own document.
    assert_eq!(
        vector_policy_nearest(&mut stable, &alice, module_hash, commit).await,
        Ok(vec![[0x01; 16]])
    );
    assert_eq!(
        vector_policy_nearest(&mut stable, &unbound, module_hash, commit).await,
        Err(Some(ApplicationErrorCode::AuthorizationDenied)),
        "a named query over a protected entity without a read binding"
    );
    let inspection = stable
        .inspect_vector_state(
            VectorStateInspection::new(
                ApplicationContract::Active,
                "Document",
                "embedding",
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(VECTOR_POLICY_ORGANIZATION)),
                VectorStateInspectionKind::Stale,
                10,
            ),
            &unbound,
        )
        .await;
    assert_eq!(
        inspection
            .as_ref()
            .err()
            .and_then(|error| error.semantic_error().map(|semantic| semantic.code())),
        Some(ApplicationErrorCode::AuthorizationDenied),
        "a vector inspection of a protected entity without a read binding: {inspection:?}"
    );
    drop(stable);
    process.shutdown_cleanly()?;
    Ok(())
}

/// Another principal's hidden source writes that are not yet re-embedded, in
/// the same organization, neither refuse it nor change its answer, while the writer,
/// who can see them, is still refused under the same declared threshold.
// req: RAP-006, RAP-007
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hidden_unembedded_rows_do_not_refuse_a_row_policy_nearest_read() -> TestResult<()> {
    use riffdb_client_rust::StableApplicationClient;
    use riffdb_errors::ApplicationErrorCode;

    let temporary = TemporaryDirectory::new()?;
    let (mut process, _, mut client, admin) =
        bootstrap_contract_process(&temporary, VECTOR_POLICY_SOURCE).await?;
    let bundle = compile_contract_source(VECTOR_POLICY_SOURCE)?;
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: bundle.lineage().as_str().to_owned(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "vector_policy".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "SimilarDocuments".into(),
                    source: VECTOR_POLICY_QUERY.into(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await?;
    assert_eq!(
        module.outcome,
        app_v1::QueryModuleDeploymentOutcome::Activated as i32,
        "{module:?}"
    );
    let module_hash: [u8; 32] = module
        .module
        .ok_or_else(|| test_failure("module descriptor"))?
        .module_hash
        .try_into()
        .map_err(|_| test_failure("module hash width"))?;
    let alice =
        vector_policy_principal(&mut client, &admin, module_hash, VECTOR_POLICY_ALICE).await?;
    let bob = vector_policy_principal(&mut client, &admin, module_hash, VECTOR_POLICY_BOB).await?;

    // Columnar source admission is startup-fixed: restart so the vector
    // projection source is admitted before application writes.
    drop(client);
    process.shutdown_cleanly()?;
    let mut process = ServerProcess::spawn(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    let address = process.wait_for_ready_address()?;
    let mut stable =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;

    // Bob's documents are embedded and current at first; they are hidden
    // from Alice by the owner-only policy.
    for document in [0x11, 0x12] {
        vector_policy_create(
            &mut stable,
            &bob,
            VECTOR_POLICY_BOB,
            document,
            [0.0, 1.0, 0.0, 0.0],
        )
        .await?;
    }
    let alice_commit = vector_policy_create(
        &mut stable,
        &alice,
        VECTOR_POLICY_ALICE,
        0x01,
        [1.0, 0.0, 0.0, 0.0],
    )
    .await?;
    let before = vector_policy_nearest(&mut stable, &alice, module_hash, alice_commit).await;
    assert_eq!(
        before,
        Ok(vec![[0x01; 16]]),
        "Alice's nearest read sees exactly her own document"
    );

    // Bob rewrites the source field of more of his private documents than
    // the declared threshold of one tolerates, without re-embedding them.
    let mut bob_commit = alice_commit;
    for document in [0x11, 0x12] {
        bob_commit = vector_policy_retitle(&mut stable, &bob, document).await?;
    }

    let after = vector_policy_nearest(&mut stable, &alice, module_hash, alice_commit).await;
    assert_eq!(
        after, before,
        "Bob's hidden, not re-embedded writes changed Alice's identical nearest read"
    );
    let after_bob_head = vector_policy_nearest(&mut stable, &alice, module_hash, bob_commit).await;
    assert_eq!(
        after_bob_head, before,
        "Alice's nearest read at Bob's commit still sees only her own document"
    );

    // Fail-closed stays intact for a principal who can see the stale rows.
    assert_eq!(
        vector_policy_nearest(&mut stable, &bob, module_hash, bob_commit).await,
        Err(Some(ApplicationErrorCode::FreshnessUnsatisfied)),
        "Bob sees two stale documents over a threshold of one"
    );
    process.shutdown_cleanly()?;
    Ok(())
}

// req: WF-011, WF-012, WF-013, TXN-001
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_sagas_complete_and_replay_over_the_default_journal() -> TestResult<()> {
    use riffdb_client_rust::{
        ApplicationCommand, ApplicationValue, ClientSagaDisposition, ClientSagaStatus,
        StableApplicationClient,
    };
    use std::collections::BTreeMap;
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, mut client, root) =
        bootstrap_contract_process(&temporary, include_str!("fixtures/checkout_saga.riff")).await?;
    let database_path = temporary.path().join("riffdb.redb");
    let capability_keys = temporary.path().join("capability.keys");
    let idempotency_keys = temporary.path().join("idempotency.keys");
    let mut seed_client =
        StableApplicationClient::connect(Endpoint::from_shared(format!("http://{address}"))?)
            .await?;
    for (command, key, value) in [
        ("SeedInventory", "sku", "available"),
        ("SeedWallet", "user_id", "balance"),
    ] {
        let input = BTreeMap::from([
            (
                "idempotency_key".to_owned(),
                ApplicationValue::String(command.to_owned()),
            ),
            (key.to_owned(), ApplicationValue::U64(1)),
            (value.to_owned(), ApplicationValue::U64(100)),
        ]);
        let request = ApplicationCommand::new(command.to_owned(), Some(1), input)?;
        let seeded = seed_client
            .execute_command(request, one_attempt(), &root)
            .await
            .map_err(|error| test_failure(format!("checkout {command}: {error:?}")))?;
        assert_eq!(seeded.outcome.as_deref(), Some("Seeded"));
    }

    const CASES: usize = 16;
    let start = Arc::new(tokio::sync::Barrier::new(CASES));
    let mut workers = tokio::task::JoinSet::new();
    for ordinal in 1..=CASES {
        let mut client = connect(address).await?;
        let start = start.clone();
        let root = root.clone();
        workers.spawn(async move {
            let saga_id =
                riffdb_types::SagaId::from_unix_milliseconds_and_random(100, [ordinal as u8; 10])?
                    .to_string();
            let input = BTreeMap::from([
                (
                    "idempotency_key".to_owned(),
                    ApplicationValue::String(format!("parallel-{ordinal}")),
                ),
                ("order_id".to_owned(), ApplicationValue::U64(ordinal as u64)),
                ("sku".to_owned(), ApplicationValue::U64(1)),
                ("user_id".to_owned(), ApplicationValue::U64(1)),
                ("quantity".to_owned(), ApplicationValue::U64(1)),
                ("amount".to_owned(), ApplicationValue::U64(1)),
                ("reject_order".to_owned(), ApplicationValue::Bool(false)),
            ]);
            start.wait().await;
            let result = client
                .start_saga(
                    "CheckoutOrder",
                    Some(&saga_id),
                    input.clone(),
                    Some(Duration::from_secs(5)),
                    one_attempt(),
                    &root,
                )
                .await?;
            assert_eq!(result.disposition, ClientSagaDisposition::Admitted);
            assert_eq!(result.instance.status, ClientSagaStatus::Completed);
            assert_eq!(result.instance.step_ledger.len(), 3);
            let mut conflicting = input.clone();
            conflicting.insert(
                "idempotency_key".to_owned(),
                ApplicationValue::String(format!("conflict-{ordinal}")),
            );
            let error = client
                .start_saga(
                    "CheckoutOrder",
                    Some(&saga_id),
                    conflicting,
                    None,
                    one_attempt(),
                    &root,
                )
                .await
                .expect_err("a saga UUID cannot admit a second idempotency key");
            let riffdb_client_rust::ApplicationClientError::Client(error) = error else {
                panic!("expected a public saga admission refusal, got {error:?}");
            };
            assert_eq!(
                error.public_error().map(|error| error.kind()),
                Some(PublicErrorKind::IdempotencyKeyReuse),
            );
            let replayed = client
                .start_saga(
                    "CheckoutOrder",
                    Some(&saga_id),
                    input,
                    None,
                    one_attempt(),
                    &root,
                )
                .await?;
            assert_eq!(replayed.disposition, ClientSagaDisposition::Replayed);
            assert_eq!(replayed.instance.step_ledger, result.instance.step_ledger);
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        });
    }
    timeout(RPC_TIMEOUT, async {
        while let Some(result) = workers.join_next().await {
            result??;
        }
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    })
    .await??;

    let freeze = ApplicationCommand::new(
        "SetInventoryFrozen",
        Some(1),
        BTreeMap::from([
            (
                "idempotency_key".to_owned(),
                ApplicationValue::String("freeze-compensation".to_owned()),
            ),
            ("sku".to_owned(), ApplicationValue::U64(1)),
            ("frozen".to_owned(), ApplicationValue::Bool(true)),
        ]),
    )?;
    let frozen = seed_client
        .execute_command(freeze, one_attempt(), &root)
        .await?;
    assert_eq!(frozen.outcome.as_deref(), Some("Updated"));
    let saga_id =
        riffdb_types::SagaId::from_unix_milliseconds_and_random(100, [0xee; 10])?.to_string();
    let input = BTreeMap::from([
        (
            "idempotency_key".to_owned(),
            ApplicationValue::String("failed-compensation".to_owned()),
        ),
        ("order_id".to_owned(), ApplicationValue::U64(100)),
        ("sku".to_owned(), ApplicationValue::U64(1)),
        ("user_id".to_owned(), ApplicationValue::U64(1)),
        ("quantity".to_owned(), ApplicationValue::U64(1)),
        ("amount".to_owned(), ApplicationValue::U64(1_000)),
        ("reject_order".to_owned(), ApplicationValue::Bool(false)),
    ]);
    let failed = client
        .start_saga(
            "CheckoutOrder",
            Some(&saga_id),
            input,
            Some(Duration::from_secs(5)),
            one_attempt(),
            &root,
        )
        .await?
        .instance;
    assert_eq!(failed.status, ClientSagaStatus::CompensationFailed);
    assert_eq!(
        failed.step_ledger.last().unwrap().outcome_name,
        "ReleaseFrozen"
    );
    process.shutdown_cleanly()?;

    let mut restarted = ServerProcess::spawn(&database_path, &capability_keys, &idempotency_keys)?;
    let mut client = connect(restarted.wait_for_ready_address()?).await?;
    client
        .resume_saga(&saga_id, one_attempt(), &root)
        .await?
        .expect("retained saga");
    let resumed = client
        .await_saga(&saga_id, Duration::from_secs(2), one_attempt(), &root)
        .await?
        .expect("retained saga");
    assert_eq!(resumed.status, ClientSagaStatus::CompensationFailed);
    let cancelled = client
        .cancel_saga(&saga_id, one_attempt(), &root)
        .await?
        .expect("retained saga");
    assert_eq!(cancelled.status, ClientSagaStatus::CompensationFailed);
    assert_eq!(cancelled.revision, failed.revision);
    assert_eq!(cancelled.step_ledger, failed.step_ledger);
    assert_eq!(cancelled.diagnostic_reason, failed.diagnostic_reason);
    restarted.shutdown_cleanly()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webhook_retry_backoff_increases_after_the_first_failure() -> TestResult<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let temporary = TemporaryDirectory::new()?;
    let database_path = temporary.path().join("riffdb.redb");
    let capability_keys = temporary.path().join("capability.keys");
    let idempotency_keys = temporary.path().join("idempotency.keys");
    let bootstrap_path = temporary.path().join("bootstrap.credential");
    write_protected_file(&capability_keys, CAPABILITY_KEY_DOCUMENT)?;
    write_protected_file(&idempotency_keys, IDEMPOTENCY_KEY_DOCUMENT)?;
    let generated = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    write_protected_file(&bootstrap_path, generated.render_document().expose_secret())?;
    let bootstrap = load_bootstrap_credential_file(&bootstrap_path)?;
    let root = CallMetadata::authenticated(bearer_credential(&bootstrap)?);

    let webhook = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let config = temporary.path().join("outbox.toml");
    std::fs::write(
        &config,
        format!(
            "[maintenance.outbox]\nkind = \"http_webhook\"\nendpoint = \"http://{}/hook\"\nmax_attempts = 64\n",
            webhook.local_addr()?,
        ),
    )?;
    let mut process = ServerProcess::spawn_with_config(
        &database_path,
        &capability_keys,
        &idempotency_keys,
        Some(&config),
    )?;
    let mut client = connect(process.wait_for_ready_address()?).await?;
    client
        .create_bootstrap_capability(
            pruned_history_bootstrap_request(&bootstrap)?,
            &bootstrap_metadata(&bootstrap)?,
        )
        .await?;
    client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: fresh_request_id_bytes()?,
                source: STREAMABLE_BUDGET_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            &root,
        )
        .await?;
    let create = CreateBudget {
        idempotency_key: "webhook-create".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        approved_amount: amount(APPROVED_MINOR_UNITS)?,
    };
    client
        .execute_with_retry(&create.idempotent_command()?, one_attempt(), &root)
        .await?;
    let allocate = AllocateBudget {
        idempotency_key: "webhook-allocate".to_owned(),
        organization_id: ORGANIZATION_ID,
        fiscal_year: FISCAL_YEAR,
        matter_id: MATTER_ID,
        amount: amount(ALLOCATED_MINOR_UNITS)?,
    };
    let response = client
        .execute_with_retry(&allocate.idempotent_command()?, one_attempt(), &root)
        .await?;
    assert_eq!(response.commit_sequence, 2);
    let mut arrivals = Vec::new();
    for _ in 0..3 {
        let (mut socket, _) = timeout(RPC_TIMEOUT, webhook.accept()).await??;
        let mut request = [0; 4_096];
        assert!(timeout(RPC_TIMEOUT, socket.read(&mut request)).await?? > 0);
        arrivals.push(Instant::now());
        socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await?;
        socket.shutdown().await?;
    }
    process.shutdown_cleanly()?;
    let second_retry_delay = arrivals[2].duration_since(arrivals[1]);
    assert!(
        second_retry_delay >= Duration::from_millis(1_800),
        "second retry arrived after only {second_retry_delay:?}"
    );
    Ok(())
}

fn replayed_commit_sequences(page: &v1::EventPage) -> TestResult<Vec<u64>> {
    page.items
        .iter()
        .map(|item| {
            item.event_id
                .map(|event_id| event_id.commit_sequence)
                .ok_or_else(|| test_failure("replayed event omitted its event ID"))
        })
        .collect()
}

/// Pins the readiness path's population-walk class.
///
/// Reads the child's own `riffdb-startup-stages-v1` census rather than timing
/// anything, so the assertion is exact and host-independent. No request or
/// activation path rebuilds a population index (ADR-0420 decision 9), so the
/// census carries no rebuild counter.
fn assert_readiness_path_rebuild_census(
    process: &ServerProcess,
    expected_walk: &str,
) -> TestResult<()> {
    let census = process.startup_census()?;
    let mode = census
        .split('\t')
        .find_map(|field| field.strip_prefix("mode="))
        .ok_or_else(|| test_failure("startup census omitted mode"))?;
    if mode != "complete_validation" {
        return Err(test_failure(format!(
            "graceful V2 daemon restart selected mode={mode}, expected complete_validation"
        )));
    }
    let population_walk = census
        .split('\t')
        .find_map(|field| field.strip_prefix("population_table_walk="))
        .ok_or_else(|| test_failure("startup census omitted population_table_walk"))?;
    if population_walk != expected_walk {
        return Err(test_failure(format!(
            "readiness path reported population_table_walk={population_walk}, expected {expected_walk}"
        )));
    }
    if census.contains("transient_index_commit_rows=")
        || census.contains("transient_index_rebuilds=")
    {
        return Err(test_failure(
            "startup census exposed a population table row count",
        ));
    }
    Ok(())
}

fn assert_graceful_shutdown_preserves_pre_command_checkpoint(
    database_path: &Path,
    seed_bytes: Option<&[u8]>,
) -> TestResult<()> {
    use riffdb_storage_api::decode_validated_prefix_checkpoint_v2;
    let observed = read_validated_prefix_checkpoint_bytes_fixture(database_path)
        .map_err(|error| test_failure(format!("checkpoint probe failed: {error:?}")))?
        .ok_or_else(|| test_failure("complete startup omitted its checkpoint"))?;
    let seed = decode_validated_prefix_checkpoint_v2(
        seed_bytes.ok_or_else(|| test_failure("seed startup omitted its checkpoint"))?,
    )?;
    let checkpoint = decode_validated_prefix_checkpoint_v2(&observed)?;
    let before = seed.value().base();
    let after = checkpoint.value().base();
    assert_eq!(after.database_id(), before.database_id());
    assert_eq!(after.history_incarnation(), before.history_incarnation());
    // ADR-0260: the first process's dirty startup took the bounded path and
    // wrote no checkpoint, so the retained checkpoint is still the seed's;
    // ADR-0188 forbids shutdown adding one that covers the commands.
    assert_eq!(
        after.checkpoint_hash(),
        before.checkpoint_hash(),
        "the bounded startup kept the seed checkpoint; shutdown must not add a checkpoint"
    );
    assert_eq!(
        after.checkpoint_commit_sequence(),
        before.checkpoint_commit_sequence()
    );
    assert_eq!(after.audit_sequence_bound(), before.audit_sequence_bound());
    assert_eq!(after.counts(), before.counts());
    assert_eq!(
        after.entity_chain_fingerprint(),
        before.entity_chain_fingerprint()
    );
    assert_eq!(
        checkpoint.value().entity_counts(),
        seed.value().entity_counts()
    );
    assert_eq!(
        checkpoint.value().entity_transition_fingerprint(),
        seed.value().entity_transition_fingerprint()
    );
    let store = RedbStore::open(database_path)
        .map_err(|error| test_failure(format!("checkpoint reopen failed: {error:?}")))?;
    let session = store
        .begin_structural_evidence(daemon_startup_inputs())
        .map_err(|error| test_failure(format!("evidence session failed: {error:?}")))?;
    // No startup reuses a clean certificate (ADR-0399); the intact record is
    // named, and the reopen consumes it.
    assert_eq!(
        session.clean_close_declined_reason(),
        "clean_startup_unsupported"
    );
    Ok(())
}

fn daemon_startup_inputs() -> StartupValidationInputs {
    let capability_key =
        DigestKeyId::new(CAPABILITY_DIGEST_KEY_ID).expect("daemon capability digest key ID");
    let idempotency_key =
        DigestKeyId::new(IDEMPOTENCY_DIGEST_KEY_ID).expect("daemon idempotency digest key ID");
    StartupValidationInputs::new(
        Timestamp::new(1_700_000_100, 0).expect("offline probe timestamp"),
        ReadableCapabilityDigestInventory::new(vec![ReadableDigestKey::v1(capability_key)])
            .expect("capability digest inventory"),
        ReadableIdempotencyDigestInventory::new(vec![ReadableDigestKey::v1(idempotency_key)])
            .expect("idempotency digest inventory"),
    )
}

/// Full startup pass over a stopped daemon database, activating the real
/// operational ports (the same open the daemon performs).
fn open_operational_offline(database_path: &Path) -> RedbOperationalPorts {
    open_operational_offline_store(
        RedbStore::open(database_path).expect("open stopped daemon database"),
    )
    .0
}

/// [`open_operational_offline`] over an already opened store, also returning
/// the store's database identity.
fn open_operational_offline_store(
    store: RedbStore,
) -> (RedbOperationalPorts, riffdb_types::DatabaseId) {
    let mut session = store
        .begin_structural_evidence(daemon_startup_inputs())
        .expect("begin structural evidence over the stopped daemon database");
    let database_id = session.database_id();
    let open_session_id = session.open_session_id();
    let limit = EvidencePageLimit::new(64).expect("bounded evidence page limit");
    let mut cursor = StructuralEvidenceCursor::start(database_id, open_session_id);
    let structural_end = loop {
        match session
            .read_structural_evidence(cursor, limit)
            .expect("read structural evidence")
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(
                    findings.is_empty(),
                    "stopped daemon database must validate clean: {findings:?}"
                );
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (history, historical_end) = validate_catalog_history(&mut session)
        .expect("validate catalog history")
        .into_parts();
    let opened = session
        .finish(structural_end, historical_end)
        .expect("finish structural evidence");
    let _ = history;
    let (_, _, _, dormant): (_, _, _, RedbDormantPorts) = opened.into_parts();
    let ports = dormant
        .into_operational_after_catalog_validation()
        .expect("activate operational ports over the stopped daemon database");
    // Offline inspection below requires exact command/outbox membership. The
    // daemon's public startup and requests retain their ordinary admission path.
    ports
        .wait_for_exact_locator_fixture_completion()
        .expect("complete the stopped database's captured native fixture source");
    (ports, database_id)
}

/// Offline preparation over the stopped daemon database: drains every pending
/// outbox intent and returns the delivered count.
fn drain_outbox_offline(database_path: &Path) -> usize {
    let mut ports = open_operational_offline(database_path);
    let delivered = deliver_all_pending_outbox(&mut ports);
    drop(ports);
    delivered
}

/// Drains every pending outbox intent through the REAL claim/succeed
/// transitions (the operator precondition for pruning: only `Delivered`
/// lifts the retention fence). Returns how many intents were delivered.
fn deliver_all_pending_outbox(ports: &mut RedbOperationalPorts) -> usize {
    let destination =
        OutboxDestinationIdV1::new("p1-test-outbox-drain").expect("bounded destination ID");
    let limit = OutboxPageLimit::new(NonZeroU16::new(16).expect("nonzero page limit"))
        .expect("bounded outbox page limit");
    let started_at = Timestamp::new(1_700_000_200, 0).expect("claim timestamp");
    let lease_deadline = Timestamp::new(1_700_000_260, 0).expect("lease deadline");
    let delivered_at = Timestamp::new(1_700_000_230, 0).expect("delivery timestamp");
    let mut delivered = 0_usize;
    loop {
        let items = match ports
            .scan_pending_outbox(None, limit)
            .expect("scan pending outbox intents")
        {
            PendingOutboxScanV1::Page { items, .. } | PendingOutboxScanV1::ExactEnd { items } => {
                items
            }
        };
        if items.is_empty() {
            break;
        }
        for item in items {
            let item = item.into_parts().0;
            let claim = OutboxClaimV1::new(
                item.event_id(),
                item.status().clone(),
                destination.clone(),
                started_at,
                lease_deadline,
            )
            .expect("well-formed outbox claim");
            let OutboxTransitionResultV1::Applied(delivering) = ports
                .claim_outbox(&claim)
                .expect("claim one pending outbox intent")
            else {
                panic!("pending outbox intent must claim exactly");
            };
            let succeed =
                OutboxSucceedV1::new(delivering, delivered_at).expect("well-formed outbox success");
            let OutboxTransitionResultV1::Applied(_) = ports
                .succeed_outbox(&succeed)
                .expect("mark one outbox intent delivered")
            else {
                panic!("claimed outbox intent must deliver exactly");
            };
            delivered += 1;
        }
    }
    delivered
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

async fn assert_principal_less_liveness(client: &mut RiffDbClient) -> TestResult<()> {
    let metadata = CallMetadata::default();
    let response = bounded_rpc(
        "principal-less process liveness",
        client.health(v1::HealthRequest { request_id: None }, &metadata),
    )
    .await?;
    assert_process_liveness(&response)
}

async fn connect(address: SocketAddr) -> TestResult<RiffDbClient> {
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(RPC_TIMEOUT)
        .timeout(RPC_TIMEOUT);
    bounded_rpc("gRPC connection", RiffDbClient::connect(endpoint)).await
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
        principal_id: "p1-maintainer".to_owned(),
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
                    permission: Some(Permission::ScanIndex(scoped(1))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::SubscribeCommits(v1::Unit {})),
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
                field_ids: vec![1, 2, 3, 4, 5],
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

fn explicit_partition_capability_request() -> TestResult<v1::CreateCapabilityRequest> {
    use v1::capability_permission::Permission;

    let scoped = |stable_id| v1::LineageScopedStableId {
        contract_lineage: CONTRACT_LINEAGE.to_owned(),
        stable_id,
    };
    Ok(v1::CreateCapabilityRequest {
        request_id: fresh_request_id_bytes()?,
        mode: v1::CapabilityCreateMode::Normal as i32,
        capability_id: generate_capability_id()?.into_bytes().to_vec(),
        principal_id: "p1-index-reader".to_owned(),
        actor_kind: v1::ActorKind::Human as i32,
        requested_lifetime_seconds: CAPABILITY_LIFETIME_SECONDS / 2,
        audiences: vec![AUDIENCE.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::Explicit(
                    v1::ExplicitPartitionScope {
                        partitions: vec![v1::ScopedPartition {
                            contract_lineage: CONTRACT_LINEAGE.to_owned(),
                            partition_key: budget_partition_key()?,
                        }],
                    },
                )),
            }),
            permissions: vec![
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadEntity(scoped(1))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ScanIndex(scoped(1))),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadHealth(v1::Unit {})),
                },
            ],
            field_visibility: vec![v1::EntityFieldVisibility {
                contract_lineage: CONTRACT_LINEAGE.to_owned(),
                entity_type_id: 1,
                field_ids: vec![1, 2, 3, 4, 5],
                secret_field_ids: Vec::new(),
            }],
            max_scan_rows: 10,
            approval_required: Vec::new(),
            row_policy: None,
            export: None,
            reimport: None,
            vector_inspection: None,
        }),
        rotates_capability_id: None,
    })
}

fn normal_capability_token(response: v1::CreateCapabilityResponse) -> TestResult<String> {
    let Some(v1::create_capability_response::Result::Normal(result)) = response.result else {
        return Err(test_failure(
            "explicit partition capability used the wrong result family",
        ));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err(test_failure(
            "explicit partition capability was not newly created",
        ));
    };
    if created.transition.is_none() || created.token.is_empty() {
        return Err(test_failure(
            "explicit partition capability response was incomplete",
        ));
    }
    Ok(created.token)
}

fn budget_partition_key() -> TestResult<Vec<u8>> {
    let aggregate = AggregateTypeId::new(1).expect("AnnualBudget has frozen nonzero ID 1");
    let mut key = PartitionKeyBuilder::new(aggregate);
    key.push_uuid(&ORGANIZATION_ID)?;
    Ok(key.finish()?.into_bytes())
}

fn bearer_credential(credential: &RetainedBootstrapCredential) -> TestResult<BearerCredential> {
    BearerCredential::new(bootstrap_token_text(credential)?).map_err(Into::into)
}

fn bootstrap_metadata(
    credential: &RetainedBootstrapCredential,
) -> TestResult<BootstrapCallMetadata> {
    let transport = TransportBootstrapCredential::new(bootstrap_token_text(credential)?)?;
    Ok(BootstrapCallMetadata::new(transport))
}

fn bootstrap_token_text(credential: &RetainedBootstrapCredential) -> TestResult<&str> {
    str::from_utf8(credential.token().expose_secret()).map_err(Into::into)
}

fn created_bootstrap_transition(
    response: v1::CreateCapabilityResponse,
) -> TestResult<v1::CapabilityTransition> {
    let Some(v1::create_capability_response::Result::Bootstrap(result)) = response.result else {
        return Err(test_failure(
            "bootstrap response used the wrong result family",
        ));
    };
    let Some(v1::bootstrap_create_capability_result::Result::Created(transition)) = result.result
    else {
        return Err(test_failure(
            "initial bootstrap did not create the capability",
        ));
    };
    if transition.administration_sequence == 0 || transition.identity.is_none() {
        return Err(test_failure("bootstrap transition was incomplete"));
    }
    Ok(transition)
}

fn replayed_bootstrap_transition(
    response: v1::CreateCapabilityResponse,
) -> TestResult<v1::CapabilityTransition> {
    let Some(v1::create_capability_response::Result::Bootstrap(result)) = response.result else {
        return Err(test_failure(
            "bootstrap replay used the wrong result family",
        ));
    };
    let Some(v1::bootstrap_create_capability_result::Result::Replayed(transition)) = result.result
    else {
        return Err(test_failure("retained bootstrap did not replay"));
    };
    Ok(transition)
}

fn assert_process_liveness(response: &v1::HealthResponse) -> TestResult<()> {
    let Some(v1::health_response::Result::PreBootstrap(report)) = response.result.as_ref() else {
        return Err(test_failure(
            "principal-less Health was not restricted process liveness",
        ));
    };
    if !report.liveness || report.readiness {
        return Err(test_failure(
            "process liveness reported readiness or failed liveness",
        ));
    }
    if v1::PreBootstrapLifecycle::try_from(report.lifecycle)
        != Ok(v1::PreBootstrapLifecycle::Unspecified)
        || !response.database_alias.is_empty()
        || !response.authentication_audience.is_empty()
    {
        return Err(test_failure(
            "process liveness disclosed a database lifecycle or identity",
        ));
    }
    Ok(())
}

fn assert_authenticated_health(
    response: &v1::HealthResponse,
    expected_status: v1::HealthStatus,
    expected_contract_version: Option<u64>,
    expected_last_commit_sequence: Option<u64>,
) -> TestResult<()> {
    if response.authentication_audience != AUDIENCE {
        return Err(test_failure(
            "authenticated Health omitted the configured authentication audience",
        ));
    }
    let Some(v1::health_response::Result::Authenticated(report)) = response.result.as_ref() else {
        return Err(test_failure("Health did not use the authenticated result"));
    };
    if report.status != expected_status as i32
        || report.active_contract_version != expected_contract_version
        || report.last_commit_sequence != expected_last_commit_sequence
    {
        return Err(test_failure(format!(
            "authenticated Health reported status={}, contract={:?}, sequence={:?}; expected status={}, contract={expected_contract_version:?}, sequence={expected_last_commit_sequence:?}",
            report.status,
            report.active_contract_version,
            report.last_commit_sequence,
            expected_status as i32,
        )));
    }
    Ok(())
}

fn assert_authoritatively_ready_health(
    response: &v1::HealthResponse,
    expected_contract_version: Option<u64>,
    expected_last_commit_sequence: Option<u64>,
) -> TestResult<()> {
    let Some(v1::health_response::Result::Authenticated(report)) = response.result.as_ref() else {
        return Err(test_failure("Health did not use the authenticated result"));
    };
    if report.active_contract_version != expected_contract_version
        || report.last_commit_sequence != expected_last_commit_sequence
    {
        return Err(test_failure(
            "authoritatively ready Health reported the wrong contract or sequence",
        ));
    }

    let expected_kinds = [
        v1::HealthComponentKind::AuthoritativeStorage,
        v1::HealthComponentKind::Catalog,
        v1::HealthComponentKind::CommitCoordinator,
        v1::HealthComponentKind::Projection,
        v1::HealthComponentKind::Outbox,
        v1::HealthComponentKind::Replication,
    ];
    let actual_kinds = report
        .components
        .iter()
        .map(|component| v1::HealthComponentKind::try_from(component.component))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| test_failure("Health reported an unknown component kind"))?;
    if actual_kinds != expected_kinds {
        return Err(test_failure(
            "Health omitted, reordered, or fabricated an authoritative/derived component",
        ));
    }
    for component in &report.components[..3] {
        if v1::HealthComponentStatus::try_from(component.status)
            != Ok(v1::HealthComponentStatus::Healthy)
        {
            return Err(test_failure(
                "authoritatively ready Health reported an unhealthy authoritative component",
            ));
        }
    }

    let mut derived_degraded = false;
    for component in &report.components[3..] {
        match v1::HealthComponentStatus::try_from(component.status) {
            Ok(v1::HealthComponentStatus::Healthy) => {}
            Ok(v1::HealthComponentStatus::Degraded) => derived_degraded = true,
            _ => {
                return Err(test_failure(
                    "authoritatively ready Health reported an unavailable derived component",
                ));
            }
        }
    }
    let expected_status = if derived_degraded {
        v1::HealthStatus::Degraded
    } else {
        v1::HealthStatus::Ready
    };
    if v1::HealthStatus::try_from(report.status) != Ok(expected_status) {
        return Err(test_failure(
            "aggregate Health did not match its authoritative and derived components",
        ));
    }
    Ok(())
}

fn assert_activated_budget_contract(response: v1::DeployContractResponse) -> TestResult<()> {
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = response.result else {
        return Err(test_failure("budget contract was not newly activated"));
    };
    if contract.contract_lineage != CONTRACT_LINEAGE
        || contract.contract_version != CONTRACT_VERSION
    {
        return Err(test_failure("activated contract identity was unexpected"));
    }
    Ok(())
}

fn authenticated_health_request() -> TestResult<v1::HealthRequest> {
    Ok(v1::HealthRequest {
        request_id: Some(fresh_request_id_bytes()?),
    })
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

fn assert_budget_entity(
    entity: &v1::Entity,
    expected_key: &[u8],
    expected_version: u64,
    expected_allocated_minor_units: i128,
) -> TestResult<()> {
    if entity.entity_key != expected_key
        || entity.entity_version != expected_version
        || entity.written_by_contract_version != CONTRACT_VERSION
    {
        return Err(test_failure(
            "budget entity identity or version was unexpected",
        ));
    }
    let record = entity
        .fields
        .as_ref()
        .ok_or_else(|| test_failure("budget entity omitted its selected fields"))?;
    let field_ids = record
        .fields
        .iter()
        .map(|field| field.field_id)
        .collect::<Vec<_>>();
    if field_ids != [Some(1), Some(3), Some(5)] {
        return Err(test_failure(
            "budget entity fields were not complete and canonical",
        ));
    }
    if decimal_minor_units(record, 3)? != APPROVED_MINOR_UNITS
        || decimal_minor_units(record, 5)? != expected_allocated_minor_units
    {
        return Err(test_failure("budget entity values were unexpected"));
    }
    if !matches!(
        value_field(record, 1)?.kind.as_ref(),
        Some(v1::value::Kind::TimestampValue(_))
    ) {
        return Err(test_failure(
            "budget entity update time was not a timestamp",
        ));
    }
    Ok(())
}

fn value_field(record: &v1::ValueRecord, field_id: u32) -> TestResult<&v1::Value> {
    record
        .fields
        .iter()
        .find(|field| field.field_id == Some(field_id))
        .and_then(|field| field.value.as_ref())
        .ok_or_else(|| test_failure("budget entity field was absent"))
}

fn decimal_minor_units(record: &v1::ValueRecord, field_id: u32) -> TestResult<i128> {
    let Some(v1::value::Kind::DecimalValue(value)) = value_field(record, field_id)?.kind.as_ref()
    else {
        return Err(test_failure("budget entity field was not decimal"));
    };
    let spec = DecimalSpec::new(28, 2)?;
    Ok(decimal_from_proto(value, spec)?.coefficient())
}

fn assert_schema_bound_allocated_outcome(response: &v1::ExecuteCommandResponse) -> TestResult<()> {
    let Some(v1::Value {
        kind: Some(v1::value::Kind::RecordValue(outcome)),
    }) = response.outcome.as_ref()
    else {
        return Err(test_failure("allocated outcome was not a record"));
    };
    let outcome_fields = outcome
        .fields
        .iter()
        .map(|field| (field.field_id, field.name.as_str()))
        .collect::<Vec<_>>();
    if outcome_fields != [(Some(1), "budget"), (Some(2), "remaining")] {
        return Err(test_failure(
            "allocated outcome omitted its exact schema-bound field names",
        ));
    }

    let Some(v1::value::Kind::RecordValue(budget)) = value_field(outcome, 1)?.kind.as_ref() else {
        return Err(test_failure("allocated budget was not a record"));
    };
    let budget_fields = budget
        .fields
        .iter()
        .map(|field| (field.field_id, field.name.as_str()))
        .collect::<Vec<_>>();
    if budget_fields
        != [
            (Some(1), "updated_at"),
            (Some(2), "fiscal_year"),
            (Some(3), "approved_amount"),
            (Some(4), "organization_id"),
            (Some(5), "allocated_amount"),
        ]
    {
        return Err(test_failure(
            "allocated budget omitted its exact schema-bound field names",
        ));
    }
    for (record, field_id) in [(budget, 3), (budget, 5), (outcome, 2)] {
        let Some(v1::value::Kind::DecimalValue(decimal)) =
            value_field(record, field_id)?.kind.as_ref()
        else {
            return Err(test_failure("schema-bound amount was not decimal"));
        };
        if decimal.precision != Some(28) || decimal.scale != 2 {
            return Err(test_failure(
                "schema-bound amount omitted exact public decimal evidence",
            ));
        }
    }
    Ok(())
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
/// `Drop` — pass, fail, or panic. This harness kills riffdbd children by
/// design, so directories orphaned when the *harness itself* is killed embed
/// the harness pid and are swept by the next run.
struct TemporaryDirectory {
    scratch: riffdb_testkit::scratch::ScratchDir,
}

impl TemporaryDirectory {
    fn new() -> io::Result<Self> {
        riffdb_testkit::scratch::ScratchDir::new("p1-restart").map(|scratch| Self { scratch })
    }

    fn path(&self) -> &Path {
        self.scratch.path()
    }
}

enum ReaperCommand {
    Kill,
}

struct ServerProcess {
    stdin: Option<ChildStdin>,
    ready: Receiver<io::Result<String>>,
    startup_census: Receiver<String>,
    storage_evidence: Receiver<String>,
    reaper_commands: SyncSender<ReaperCommand>,
    exited: Receiver<io::Result<ExitStatus>>,
    reaper: Option<JoinHandle<()>>,
    stdout: Option<JoinHandle<usize>>,
    stderr: Option<JoinHandle<usize>>,
    retained_stderr: Arc<Mutex<Vec<String>>>,
    exit_observed: bool,
}

impl ServerProcess {
    fn spawn(
        database_path: &Path,
        capability_keys_path: &Path,
        idempotency_keys_path: &Path,
    ) -> io::Result<Self> {
        Self::spawn_with_config(
            database_path,
            capability_keys_path,
            idempotency_keys_path,
            None,
        )
    }

    fn spawn_with_config(
        database_path: &Path,
        capability_keys_path: &Path,
        idempotency_keys_path: &Path,
        config_path: Option<&Path>,
    ) -> io::Result<Self> {
        Self::spawn_with_environment(
            database_path,
            capability_keys_path,
            idempotency_keys_path,
            config_path,
            &[],
        )
    }

    fn spawn_with_environment(
        database_path: &Path,
        capability_keys_path: &Path,
        idempotency_keys_path: &Path,
        config_path: Option<&Path>,
        environment: &[(&str, &str)],
    ) -> io::Result<Self> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_riffdbd"));
        command.envs(environment.iter().copied());
        if let Some(path) = config_path {
            command.arg("--config").arg(path);
        }
        command
            .arg("--database")
            .arg(database_path)
            .arg("--listen")
            .arg("127.0.0.1:0")
            .arg("--environment")
            .arg(ENVIRONMENT)
            .arg("--audience")
            .arg(AUDIENCE)
            .arg("--backup-root")
            .arg(
                database_path
                    .parent()
                    .expect("test database has parent")
                    .join("backups"),
            )
            .arg("--projections-root")
            .arg(
                database_path
                    .parent()
                    .expect("test database has parent")
                    .join("projections"),
            )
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

        let (ready_sender, ready) = mpsc::sync_channel(1);
        let stdout = thread::spawn(move || read_ready_then_drain(stdout, ready_sender));
        let retained_stderr = Arc::new(Mutex::new(Vec::new()));
        let retained_stderr_worker = Arc::clone(&retained_stderr);
        let (startup_census_sender, startup_census) = mpsc::sync_channel(1);
        let (storage_evidence_sender, storage_evidence) =
            mpsc::sync_channel(MAX_STORAGE_EVIDENCE_LINES);
        let stderr = thread::spawn(move || {
            drain_stream(
                stderr,
                retained_stderr_worker,
                startup_census_sender,
                storage_evidence_sender,
            )
        });
        let (reaper_commands, commands) = mpsc::sync_channel(1);
        let (exit_sender, exited) = mpsc::sync_channel(1);
        let reaper = thread::spawn(move || reap_child(child, commands, exit_sender));

        Ok(Self {
            stdin: Some(stdin),
            ready,
            startup_census,
            storage_evidence,
            reaper_commands,
            exited,
            reaper: Some(reaper),
            stdout: Some(stdout),
            stderr: Some(stderr),
            retained_stderr,
            exit_observed: false,
        })
    }

    /// Waits for the next storage evidence line the child writes, in either
    /// log format. The deadline only bounds a failure.
    fn next_storage_evidence(&self, deadline: Duration) -> TestResult<String> {
        self.storage_evidence
            .recv_timeout(deadline)
            .map_err(|_| test_failure("riffdbd wrote no storage evidence line"))
    }

    /// Storage evidence lines written after the last one received, once the
    /// child has exited.
    fn remaining_storage_evidence(&self) -> Vec<String> {
        self.storage_evidence.try_iter().collect()
    }

    /// Bounded copy of the child's retained stderr diagnostic lines.
    fn stderr_lines(&self) -> Vec<String> {
        self.retained_stderr
            .lock()
            .map(|lines| lines.clone())
            .unwrap_or_default()
    }

    /// Waits for the child's `riffdb-startup-stages-v1` census.
    fn startup_census(&self) -> TestResult<String> {
        receive_startup_census(&self.startup_census, PROCESS_START_TIMEOUT)
    }

    fn wait_for_ready_address(&self) -> TestResult<SocketAddr> {
        let line = match self.ready.recv_timeout(PROCESS_START_TIMEOUT) {
            Ok(result) => result?,
            Err(RecvTimeoutError::Timeout) => {
                return Err(test_failure("riffdbd readiness line timed out"));
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(test_failure("riffdbd readiness reader disconnected"));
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

    /// Waits for the daemon to exit on its own, returning its status.
    fn wait_for_exit(&mut self, deadline: Duration) -> TestResult<ExitStatus> {
        match self.exited.recv_timeout(deadline) {
            Ok(result) => {
                self.exit_observed = true;
                self.join_threads()?;
                Ok(result?)
            }
            Err(RecvTimeoutError::Timeout) => Err(test_failure("riffdbd did not exit")),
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

fn read_ready_then_drain(stdout: ChildStdout, ready: SyncSender<io::Result<String>>) -> usize {
    let mut reader = BufReader::new(stdout);
    let line = read_bounded_line(&mut reader, MAX_READY_LINE_BYTES);
    let line_bytes = line.as_ref().map_or(0, String::len);
    let _ = ready.send(line);
    line_bytes.saturating_add(drain_reader(&mut reader))
}

fn read_bounded_line(reader: &mut impl Read, maximum: usize) -> io::Result<String> {
    let mut bytes = Vec::with_capacity(maximum.min(64));
    let mut byte = [0_u8; 1];
    loop {
        match reader.read(&mut byte)? {
            0 => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "readiness line missing",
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

/// Drains stderr while retaining the bounded diagnostic lines this suite
/// asserts on.
///
/// `riffdbd` publishes its startup stage census and startup-selection line on
/// stderr, because the stdout readiness stream is a checked protocol whose
/// first line must be the ready line. Discarding stderr entirely meant those
/// lines could not be asserted, which is how a readiness-path regression stayed
/// invisible to this suite.
fn receive_startup_census(
    startup_census: &Receiver<String>,
    deadline: Duration,
) -> TestResult<String> {
    match startup_census.recv_timeout(deadline) {
        Ok(line) => Ok(line),
        Err(RecvTimeoutError::Timeout) => Err(test_failure("riffdbd startup census timed out")),
        Err(RecvTimeoutError::Disconnected) => {
            Err(test_failure("riffdbd startup census reader disconnected"))
        }
    }
}

fn drain_stream(
    stderr: ChildStderr,
    retained: Arc<Mutex<Vec<String>>>,
    startup_census: SyncSender<String>,
    storage_evidence: SyncSender<String>,
) -> usize {
    let mut reader = BufReader::new(stderr);
    let mut total = 0_usize;
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => return total,
            Ok(read) => {
                total = total.saturating_add(read);
                let line = line.trim_end().to_owned();
                if line.starts_with(STARTUP_CENSUS_PREFIX) {
                    let _ = startup_census.try_send(line.clone());
                }
                if STORAGE_EVIDENCE_FAMILIES
                    .iter()
                    .any(|family| line.contains(family))
                {
                    let _ = storage_evidence.try_send(line.clone());
                }
                if let Ok(mut retained) = retained.lock()
                    && retained.len() < MAX_RETAINED_STDERR_LINES
                {
                    retained.push(line);
                }
            }
        }
    }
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

/// Uses the actual command graph produced over gRPC above, including outcome,
/// provenance, audit, event and entity links, as the bootstrap source.
async fn rebuild_bootstrap_from_stopped_budget_daemon(database_path: &Path) -> TestResult<()> {
    use riffdb_catalog::ActiveCatalogSnapshot;
    use riffdb_projection::evaluate_and_prepare_projection_commit;
    use riffdb_server::replication_bootstrap::{BootstrapProjectionRebuild, BootstrapReceiverJobs};
    use riffdb_storage_api::{
        AuthoritativeScanReader, CheckedProjectionSchema, CommitScanPageV1, CommitScanRequest,
        ProjectionApplyResult, ProjectionControlOperation, ProjectionControlResult,
        ProjectionLifecycleV1, ProjectionMutationRepository, ProjectionRecoveryPageLimit,
        ProjectionRecoveryRepository, ReplicationSourceHoldIdV1,
    };
    use riffdb_storage_redb::{RedbBootstrapMaterializer, RedbBootstrapStage};
    use riffdb_types::{CommitSequence, FrontierPosition, ProjectionIdentity};
    let mut ports = open_operational_offline(database_path);
    let active = ActiveCatalogSnapshot::read(&ports)?.expect("source catalog");
    let plan = &active.bundle().bundle().projections()[0];
    let identity = ProjectionIdentity::new(
        active.pointer().lineage().clone(),
        plan.projection_id(),
        plan.plan_hash(),
    );
    let resolved = active.resolve_projection(&identity)?;
    let schema = CheckedProjectionSchema::new(
        active
            .bundle()
            .bundle()
            .bound_projection_group_schema(plan.projection_id())
            .expect("source schema"),
    );
    let controls = ports.scan_projection_controls(
        None,
        ProjectionRecoveryPageLimit::new(NonZeroU16::new(64).expect("page"))?,
    )?;
    let mut control = controls
        .controls()
        .iter()
        .map(|item| item.value())
        .find(|control| control.identity() == &identity)
        .cloned()
        .expect("daemon installed projection");
    if control.lifecycle() == ProjectionLifecycleV1::Building {
        let ProjectionControlResult::Updated(updated) =
            ports.transition_projection_control(ProjectionControlOperation::StartInitialScan {
                expected: control,
            })?
        else {
            panic!("start source replay");
        };
        control = updated;
    }
    let position = control
        .candidate()
        .or(control.published())
        .expect("retained source generation");
    let limit = StorageScanLimit::new(1).expect("one commit");
    let mut request = match position.frontier() {
        FrontierPosition::BeforeFirst => CommitScanRequest::initial(limit),
        FrontierPosition::AppliedThrough(sequence) => {
            CommitScanRequest::initial_after(sequence, limit)
        }
    };
    loop {
        let page = ports.scan_commits(request)?;
        for record in page.records() {
            let apply = evaluate_and_prepare_projection_commit(
                &resolved,
                schema.clone(),
                position.generation(),
                record.value(),
                &ports,
            )?;
            let ProjectionApplyResult::Applied {
                control: updated, ..
            } = ports.apply_projection(&apply)?
            else {
                panic!("source apply");
            };
            control = updated;
        }
        match page {
            CommitScanPageV1::Page {
                next_after,
                inclusive_upper: FrontierPosition::AppliedThrough(upper),
                ..
            } => request = CommitScanRequest::continuing(next_after, upper, limit)?,
            CommitScanPageV1::ExactEnd { .. } => break,
            _ => panic!("nonempty source page requires a head"),
        }
    }
    assert_eq!(
        control.frontier_for(position.generation()),
        Some(FrontierPosition::AppliedThrough(
            CommitSequence::new(2).expect("two real commands")
        ))
    );
    let root = database_path.parent().expect("test scope");
    let held = ports.prepare_replication_bootstrap_v3(
        &root.join("bootstrap-source"),
        ReplicationSourceHoldIdV1::new([0x5b; 16]).expect("nonzero hold ID"),
    )?;
    let manifest = held.manifest();
    let mut transfer = RedbBootstrapStage::create(&root.join("bootstrap-transfer"), manifest)?;
    for ordinal in 1..=manifest.page_count() {
        transfer.append(&held.read_page(ordinal)?.encode()?)?;
    }
    let mut materializer = RedbBootstrapMaterializer::create(
        &root.join("bootstrap-candidate"),
        transfer.into_materialization_input()?,
    )?;
    while materializer.copy_next_page()?.is_some() {}
    let cancellation = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut rebuild = BootstrapProjectionRebuild::new(
        materializer.finish(
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )?,
        daemon_startup_inputs(),
        cancellation,
    )?;
    // Reopen after bounded replay work: the new worker must bind fresh catalog
    // evidence and continue from locally durable markers without double apply.
    for _ in 0..3 {
        assert!(!rebuild.advance()?);
    }
    drop(rebuild);
    let jobs = BootstrapReceiverJobs::new();
    let transfer = jobs
        .resume(root.join("bootstrap-transfer"), manifest)
        .await?;
    let mut rebuild = transfer
        .materialize(
            root.join("bootstrap-candidate"),
            true,
            daemon_startup_inputs(),
            riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10])
                .unwrap(),
        )
        .await?;
    let mut steps = 3;
    while !rebuild.advance().await? {
        steps += 1;
        assert!(steps < 100);
    }
    assert!(
        steps >= 5,
        "nonempty generation replayed before final scrub"
    );
    let live = root.join("bootstrap-live.redb");
    let mut applier = rebuild.publish_and_activate(live.clone()).await?;
    assert!(riffdb_storage_redb::RedbFollowerStore::open(&live).is_err());
    assert_eq!(applier.journal_tail_history()?, manifest.fence().history());
    let acknowledged = applier.acknowledge_durable_position()?;
    assert_eq!(acknowledged, manifest.fence().history().tail());
    ports.attach_replication_bootstrap_v3(manifest, acknowledged)?;
    // The real receiver has now durably published, passed the production proof
    // join and acknowledged. Its tail begins at the exact manifest successor.
    let pin = ports.published_changelog_snapshot_v3()?;
    let handshake = riffdb_storage_api::ReplicationHandshakeV3::new(
        manifest.fence().history().lineage(),
        acknowledged,
        riffdb_storage_api::ChangelogFrameV3::IDENTITY,
        manifest.fence().history().lineage().catalog_digest(),
        riffdb_storage_api::MAX_CHANGELOG_FRAME_BYTES as u64,
        riffdb_storage_api::MAX_STAGED_COMMANDS as u64,
    )?;
    let mut tail = riffdb_storage_api::ChangelogFrameCursorV3::open(pin.as_ref(), handshake)?;
    let mut frames = 0;
    while let Some(frame) = tail.next_frame()? {
        applier.apply_frame(frame.as_bytes())?;
        frames += 1;
        assert!(frames < 10);
    }
    assert!(
        frames > 0,
        "source registration and attachment receipts follow the fence"
    );
    assert_eq!(applier.acknowledge_durable_position()?, tail.position());
    applier.close()?;
    Ok(())
}
