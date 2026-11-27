#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proof that structurally invalid `riffdb.v1` requests return one
//! fixed, checked `Validation` error (ADR-0391), while `riffdb.app.v1` keeps its
//! `ApplicationError` `InvalidRequest` envelope.
//!
//! Every call is authenticated and travels over verified TLS to a real
//! `riffdbd` child process. Malformed bodies are sent through a raw-bytes
//! `tonic::client::Grpc` codec, because the generated stubs validate outbound
//! messages and would refuse these bodies before sending them.

use std::error::Error;
use std::fs;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use riffdb_auth::bootstrap_secret::{
    BootstrapCredential as RetainedBootstrapCredential, SystemEntropy,
    generate_bootstrap_credential,
};
use riffdb_client_rust::generated::legal_spend::CONTRACT_LINEAGE;
use riffdb_client_rust::{
    ApplyContractMigration, AttemptBudget, BearerCredential, BootstrapCallMetadata,
    BootstrapCredential as TransportBootstrapCredential, CallMetadata, ClientError,
    ContractMigrationOperationId, DatabaseAlias, MigrationBundleHash, RiffDbClient,
    generate_contract_migration_operation_id, generate_request_id, v1,
};
use riffdb_errors::{
    ApplicationError, ApplicationErrorCode, ApplicationErrorContext, ApplicationOperation,
    PublicError, PublicErrorDetails, PublicErrorKind, ValidationCode, ValidationIssue,
    ValidationIssues, ValidationPath,
};
use riffdb_proto::app::v1 as app_v1;
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};
use tonic::client::Grpc;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Status};

const CHILD_MODE: &str = "RIFFDB_STRUCTURAL_VALIDATION_CHILD";
const UPDATE_VECTORS: &str = "RIFFDB_UPDATE_STRUCTURAL_VALIDATION_VECTORS";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);
const AUDIENCE: &str = "riffdb-structural-validation-test";
const BOOTSTRAP_UNIX_MILLISECONDS: u64 = 1_700_000_000_000;
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";
const BUDGET_CONTRACT: &str = include_str!("../../contracts/examples/budget.riff");
/// The fixed request bytes every sentinel-bearing rejection carries.
const SENTINEL: &[u8] = b"RIFFDB-SVE-SENTINEL-c0ffee";
/// The fixed public message of every authentication refusal.
const UNAUTHENTICATED_MESSAGE: &str = "authentication failed";
/// The static public message of every validation error.
const VALIDATION_MESSAGE: &str = "request validation failed";
/// Golden vectors decoded independently by `scripts/check-structural-validation-vectors`.
const VECTORS_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/proto/structural-validation-vectors-v1.txt"
);
const VECTORS_HEADER: &str = "# riffdb.structural-validation-vectors/v1\n\
# Captured from a real riffdbd by tests/grpc/structural_validation.rs (ADR-0391).\n\
# Regenerate with RIFFDB_UPDATE_STRUCTURAL_VALIDATION_VECTORS=1; never hand-edit.\n";

static NEXT_ROOT: AtomicU64 = AtomicU64::new(1);

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn main() -> ExitCode {
    if std::env::var_os(CHILD_MODE).is_some() {
        return riffdb_server::riffdbd_main();
    }
    match structural_validation_real_daemon() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("structural validation acceptance failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn structural_validation_real_daemon() -> TestResult<()> {
    let root = TestRoot::new()?;
    let port = reserve_loopback_port()?;
    let config = root.write_daemon_config(port)?;
    let mut process = ChildProcessController::spawn(&child_specification(config)?)?;
    let readiness = process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
    if readiness != format!("{READY_PREFIX}127.0.0.1:{port}") {
        return Err("TLS daemon published an unexpected readiness endpoint".into());
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let outcome = runtime.block_on(async {
        let daemon = Daemon::connect(port, &root.path().join("ca.pem")).await?;
        // Every requirement runs, so one failure never hides another.
        let mut failures = Vec::new();
        for (label, result) in [
            (
                "SVE-001",
                a_body_the_strict_decoder_rejects_gets_a_typed_validation_error(&daemon).await,
            ),
            (
                "SVE-002",
                a_request_that_fails_conversion_gets_a_typed_validation_error(&daemon).await,
            ),
            (
                "SVE-003",
                the_rust_client_reports_a_rejected_migration_bundle_as_validation(&daemon).await,
            ),
            (
                "SVE-004",
                structural_validation_errors_echo_no_request_bytes(&daemon).await,
            ),
            (
                "SVE-006",
                application_rpc_structural_rejection_keeps_the_application_envelope(&daemon).await,
            ),
            (
                "ordering",
                authentication_precedes_structural_validation(&daemon).await,
            ),
            (
                "session",
                every_riffdb_v1_structural_rejection_is_the_fixed_error(&daemon).await,
            ),
            (
                "replication",
                replication_structural_rejection_is_the_fixed_error(&daemon).await,
            ),
            (
                "admission",
                admission_precedes_structural_validation(&daemon).await,
            ),
        ] {
            match result {
                Ok(()) => eprintln!("structural-validation {label} ok"),
                Err(error) => {
                    eprintln!("structural-validation {label} FAILED: {error}");
                    failures.push(label);
                }
            }
        }
        if !failures.is_empty() {
            return Err(format!("failed requirements: {failures:?}").into());
        }
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    });
    drop(runtime);
    let exit = process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
    outcome?;
    if !exit.status.success() {
        return Err("the daemon did not drain cleanly".into());
    }
    eprintln!("structural-validation phase=complete");
    Ok(())
}

// req: SVE-001, API-001
async fn a_body_the_strict_decoder_rejects_gets_a_typed_validation_error(
    daemon: &Daemon,
) -> TestResult<()> {
    for (path, body) in [
        ("/riffdb.v1.AdminService/Health", malformed_body(1)),
        ("/riffdb.v1.CommitService/GetCommit", malformed_body(1)),
        (
            "/riffdb.v1.AdminService/CreateOfflineBackup",
            malformed_body(3),
        ),
        ("/riffdb.v1.CommandService/Execute", malformed_body(2)),
    ] {
        let status = daemon
            .unary(path, body, daemon.authenticated_metadata())
            .await
            .err()
            .ok_or_else(|| format!("{path}: a malformed body was accepted"))?;
        assert_structural_validation(path, &status)?;
        daemon.assert_next_call_succeeds(path).await?;
    }
    Ok(())
}

// req: SVE-002
async fn a_request_that_fails_conversion_gets_a_typed_validation_error(
    daemon: &Daemon,
) -> TestResult<()> {
    let decoder = daemon
        .unary(
            "/riffdb.v1.AdminService/Health",
            malformed_body(1),
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("the decoder reference rejection was accepted")?;
    assert_structural_validation("decoder reference", &decoder)?;

    let migration = daemon
        .unary(
            "/riffdb.v1.AdminService/ApplyContractMigration",
            undecodable_migration_request()?,
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("undecodable migration bundles were accepted")?;
    let capability = daemon
        .unary(
            "/riffdb.v1.AdminService/CreateCapability",
            prost_bytes(&v1::CreateCapabilityRequest {
                request_id: fresh_request_id()?,
                mode: v1::CapabilityCreateMode::Unspecified as i32,
                ..v1::CreateCapabilityRequest::default()
            }),
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("an unspecified capability create mode was accepted")?;
    let mut malformed_timeout = daemon.authenticated_metadata();
    malformed_timeout.insert("grpc-timeout", MetadataValue::from_static("1X"));
    let watch = daemon
        .server_streaming(
            "/riffdb.v1.QueryService/WatchNamedQuery",
            prost_bytes(&v1::WatchNamedQueryRequest {
                request_id: fresh_request_id()?,
                reactive_module_hash: vec![0x5a; 32],
                operation_name: "Watched".to_owned(),
                parameters: Vec::new(),
                cursor: None,
            }),
            malformed_timeout,
        )
        .await
        .err()
        .ok_or("a malformed grpc-timeout was accepted")?;

    for (label, status) in [
        ("ApplyContractMigration", &migration),
        ("CreateCapability", &capability),
        ("WatchNamedQuery", &watch),
    ] {
        assert_structural_validation(label, status)?;
        if status.code() != decoder.code()
            || status.message() != decoder.message()
            || status.details() != decoder.details()
        {
            return Err(format!("{label}: conversion rejection differs from the decoder").into());
        }
        daemon.assert_next_call_succeeds(label).await?;
    }

    // Discriminating control for the malformed header: the same authenticated
    // Health request is rejected with `1X` and served with `5S`, so the header
    // alone causes the rejection on the pre-admission path WatchNamedQuery uses.
    let health = || -> TestResult<Vec<u8>> {
        Ok(prost_bytes(&v1::HealthRequest {
            request_id: Some(fresh_request_id()?),
        }))
    };
    let mut malformed = daemon.authenticated_metadata();
    malformed.insert("grpc-timeout", MetadataValue::from_static("1X"));
    let rejected = daemon
        .unary("/riffdb.v1.AdminService/Health", health()?, malformed)
        .await
        .err()
        .ok_or("Health with a malformed grpc-timeout was accepted")?;
    assert_structural_validation("Health grpc-timeout 1X", &rejected)?;
    let mut wellformed = daemon.authenticated_metadata();
    wellformed.insert("grpc-timeout", MetadataValue::from_static("5S"));
    let served = daemon
        .unary("/riffdb.v1.AdminService/Health", health()?, wellformed)
        .await
        .map_err(|status| format!("Health with grpc-timeout 5S failed: {status:?}"))?;
    if <v1::HealthResponse as prost::Message>::decode(served.as_slice())?
        .result
        .is_none()
    {
        return Err("Health with grpc-timeout 5S returned no health".into());
    }

    // StreamEventConsumer rejects a zero maximum wait with the same error.
    let zero_wait = daemon
        .server_streaming(
            "/riffdb.v1.EventService/StreamEventConsumer",
            prost_bytes(&consume_event_stream_request(0)?),
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("StreamEventConsumer with a zero maximum wait was accepted")?;
    assert_structural_validation("StreamEventConsumer zero wait", &zero_wait)?;
    if zero_wait.details() != decoder.details() {
        return Err("StreamEventConsumer zero wait differs from the decoder".into());
    }
    daemon
        .assert_next_call_succeeds("StreamEventConsumer zero wait")
        .await
}

// ADR-0391 decision 4: on an authenticated RPC, credential checks run before
// the `grpc-timeout` header or the body is examined. The restore case covers
// ADR-0394's named exception: a missing credential is still refused first.
// req: SVE-002, SVE-007
async fn authentication_precedes_structural_validation(daemon: &Daemon) -> TestResult<()> {
    let get_commit = || -> TestResult<Vec<u8>> {
        Ok(prost_bytes(&v1::GetCommitRequest {
            request_id: fresh_request_id()?,
            ..v1::GetCommitRequest::default()
        }))
    };
    for (label, mut metadata) in [
        ("no credential", database_metadata()),
        ("bogus bearer", bogus_bearer_metadata()),
    ] {
        metadata.insert("grpc-timeout", MetadataValue::from_static("1X"));
        for (path, body) in [
            ("/riffdb.v1.CommitService/GetCommit", get_commit()?),
            ("/riffdb.v1.CommandService/Execute", malformed_body(2)),
            (
                "/riffdb.v1.AdminService/ApplyContractMigration",
                undecodable_migration_request()?,
            ),
            (
                "/riffdb.v1.AdminService/CreateCapability",
                malformed_body(1),
            ),
        ] {
            let status = daemon
                .unary(path, body, metadata.clone())
                .await
                .err()
                .ok_or_else(|| format!("{path} ({label}): the call was accepted"))?;
            assert_unauthenticated(&format!("{path} ({label}, grpc-timeout 1X)"), &status)?;
        }
        for (path, body) in [
            (
                "/riffdb.v1.QueryService/WatchNamedQuery",
                prost_bytes(&v1::WatchNamedQueryRequest {
                    request_id: fresh_request_id()?,
                    reactive_module_hash: vec![0x5a; 32],
                    operation_name: "Watched".to_owned(),
                    parameters: Vec::new(),
                    cursor: None,
                }),
            ),
            (
                "/riffdb.v1.EventService/StreamEventConsumer",
                prost_bytes(&consume_event_stream_request(0)?),
            ),
            (
                "/riffdb.v1.ReplicationService/StreamChangelog",
                malformed_body(1),
            ),
        ] {
            let status = daemon
                .server_streaming(path, body, metadata.clone())
                .await
                .err()
                .ok_or_else(|| format!("{path} ({label}): the call was accepted"))?;
            assert_unauthenticated(&format!("{path} ({label}, grpc-timeout 1X)"), &status)?;
        }
        // ADR-0394: the restore RPCs refuse a missing credential before
        // decoding; a presented credential is verified after the body selects
        // the path, so only the credential-free case is checked here.
        if label == "no credential" {
            for path in [
                "/riffdb.v1.AdminService/RestoreOfflineBackup",
                "/riffdb.v1.AdminService/RestoreArchivedBackup",
            ] {
                let status = daemon
                    .unary(path, malformed_body(3), metadata.clone())
                    .await
                    .err()
                    .ok_or_else(|| format!("{path} ({label}): the call was accepted"))?;
                assert_unauthenticated(&format!("{path} ({label}, grpc-timeout 1X)"), &status)?;
            }
        }
        let (_, session) = daemon
            .bidi_streaming(
                "/riffdb.v1.ApplicationSessionService/Open",
                vec![prost_bytes(&v1::ApplicationSessionRequest {
                    correlation_id: 1,
                    request: None,
                })],
                metadata.clone(),
            )
            .await;
        let session = session.ok_or_else(|| format!("session Open ({label}) was accepted"))?;
        assert_unauthenticated(
            &format!("session Open ({label}, grpc-timeout 1X)"),
            &session,
        )?;
    }

    // CreateCapability verifies the presented bearer before the create mode.
    for mode in [99, v1::CapabilityCreateMode::Unspecified as i32] {
        let status = daemon
            .unary(
                "/riffdb.v1.AdminService/CreateCapability",
                prost_bytes(&v1::CreateCapabilityRequest {
                    request_id: fresh_request_id()?,
                    mode,
                    ..v1::CreateCapabilityRequest::default()
                }),
                bogus_bearer_metadata(),
            )
            .await
            .err()
            .ok_or("CreateCapability with a bogus bearer was accepted")?;
        assert_unauthenticated(
            &format!("CreateCapability bogus bearer mode {mode}"),
            &status,
        )?;
    }
    daemon.assert_next_call_succeeds("ordering").await
}

// ADR-0391 decision 1: every riffdb.v1 structural rejection, including each
// application session establishment and in-session site, is the one fixed error.
// req: SVE-002
async fn every_riffdb_v1_structural_rejection_is_the_fixed_error(
    daemon: &Daemon,
) -> TestResult<()> {
    const OPEN: &str = "/riffdb.v1.ApplicationSessionService/Open";
    let open = |protocol_version: u32, contract: Option<app_v1::ContractSelector>| {
        Ok::<_, Box<dyn Error + Send + Sync>>(prost_bytes(&v1::ApplicationSessionRequest {
            correlation_id: 1,
            request: Some(v1::application_session_request::Request::Open(
                v1::ApplicationSessionOpen {
                    protocol_version,
                    contract,
                    query_module_hashes: Vec::new(),
                    application_lock_hash: vec![0x10; 32],
                    requested_max_in_flight: 4,
                    request_id: fresh_request_id()?,
                },
            )),
        }))
    };
    let cancel = prost_bytes(&v1::ApplicationSessionRequest {
        correlation_id: 2,
        request: Some(v1::application_session_request::Request::Cancel(
            v1::ApplicationSessionCancel {
                target_correlation_id: 1,
            },
        )),
    });
    let missing_request = prost_bytes(&v1::ApplicationSessionRequest {
        correlation_id: 2,
        request: None,
    });
    // Wire-valid on its own, so only the session's monotonic check rejects it.
    let reused_correlation = prost_bytes(&v1::ApplicationSessionRequest {
        correlation_id: 1,
        request: Some(v1::application_session_request::Request::Cancel(
            v1::ApplicationSessionCancel {
                target_correlation_id: 7,
            },
        )),
    });
    let second_open = {
        let mut message = <v1::ApplicationSessionRequest as prost::Message>::decode(
            open(1, Some(daemon.contract.clone()))?.as_slice(),
        )?;
        message.correlation_id = 2;
        prost_bytes(&message)
    };
    let cases: Vec<(&str, Vec<Vec<u8>>, usize)> = vec![
        ("session with no first message", Vec::new(), 0),
        (
            "session first message without a request",
            vec![prost_bytes(&v1::ApplicationSessionRequest {
                correlation_id: 1,
                request: None,
            })],
            0,
        ),
        ("session opened by a cancel", vec![cancel.clone()], 0),
        (
            "session with an unknown protocol",
            vec![open(99, Some(daemon.contract.clone()))?],
            0,
        ),
        ("session without a contract", vec![open(1, None)?], 0),
        (
            "established session message without a request",
            vec![open(1, Some(daemon.contract.clone()))?, missing_request],
            1,
        ),
        (
            "established session reusing a correlation",
            vec![open(1, Some(daemon.contract.clone()))?, reused_correlation],
            1,
        ),
        (
            "established session opened twice",
            vec![open(1, Some(daemon.contract.clone()))?, second_open],
            1,
        ),
    ];
    for (label, messages, expected_responses) in cases {
        let (responses, status) = daemon
            .bidi_streaming(OPEN, messages, daemon.authenticated_metadata())
            .await;
        let status = status.ok_or_else(|| format!("{label}: the session was not rejected"))?;
        assert_structural_validation(label, &status)?;
        if responses.len() != expected_responses {
            return Err(format!(
                "{label}: expected {expected_responses} responses before the rejection, got {}",
                responses.len()
            )
            .into());
        }
        daemon.assert_next_call_succeeds(label).await?;
    }
    daemon.assert_next_call_succeeds("session").await
}

// Replication: an authenticated malformed epoch vote and changelog request get
// the same fixed error after authentication.
// req: SVE-002
async fn replication_structural_rejection_is_the_fixed_error(daemon: &Daemon) -> TestResult<()> {
    let mut changelog = raw_length_delimited(1, &SENTINEL[..3]);
    changelog.extend(raw_length_delimited(2, &[0; 16]));
    let changelog = daemon
        .server_streaming(
            "/riffdb.v1.ReplicationService/StreamChangelog",
            changelog,
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("a malformed changelog request was accepted")?;
    assert_structural_validation("StreamChangelog", &changelog)?;
    if contains(changelog.message().as_bytes(), SENTINEL)
        || contains(changelog.details(), &SENTINEL[..3])
    {
        return Err("changelog: the rejection echoed request bytes".into());
    }
    // A wrong credential learns nothing about its malformed body.
    let unauthenticated = daemon
        .server_streaming(
            "/riffdb.v1.ReplicationService/StreamChangelog",
            malformed_body(1),
            bogus_bearer_metadata(),
        )
        .await
        .err()
        .ok_or("an unauthenticated changelog request was accepted")?;
    assert_unauthenticated("bogus-bearer changelog", &unauthenticated)?;
    daemon.assert_next_call_succeeds("replication").await
}

// ADR-0391 decision 4: readiness admission runs before authentication and the
// body. On this standalone primary follower promotion and bootstrap are not
// admitted, so even an authenticated caller with a corrupt body receives
// StorageUnavailable, not the validation error. The hand-built election's epoch
// vote is no longer served at all (ADR-0387 decision 14).
// req: SVE-002
async fn admission_precedes_structural_validation(daemon: &Daemon) -> TestResult<()> {
    let vote = daemon
        .unary(
            "/riffdb.v1.ReplicationVoteService/RequestReplicationEpochVote",
            SENTINEL.to_vec(),
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("the removed epoch vote was served")?;
    let mut failures = Vec::new();
    if vote.code() != Code::Unimplemented {
        failures.push(format!(
            "removed epoch vote: expected UNIMPLEMENTED, got {:?}",
            vote.code()
        ));
    }
    let promote = daemon
        .unary(
            "/riffdb.v1.AdminService/PromoteFollower",
            malformed_body(1),
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("an unadmitted follower promotion was accepted")?;
    if let Err(error) =
        assert_storage_unavailable("authenticated corrupt PromoteFollower", &promote)
    {
        failures.push(error.to_string());
    }
    let credential = generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
    let mut bootstrap = database_metadata();
    bootstrap.insert_bin(
        "riffdb-bootstrap-token-bin",
        tonic::metadata::MetadataValue::from_bytes(credential.token().expose_secret()),
    );
    let capability = daemon
        .unary(
            "/riffdb.v1.AdminService/CreateCapability",
            malformed_body(1),
            bootstrap,
        )
        .await
        .err()
        .ok_or("a bootstrap after bootstrap was accepted")?;
    if let Err(error) =
        assert_storage_unavailable("corrupt bootstrap CreateCapability", &capability)
    {
        failures.push(error.to_string());
    }
    if !failures.is_empty() {
        return Err(failures.join("; ").into());
    }
    daemon.assert_next_call_succeeds("admission").await
}

// req: SVE-003
async fn the_rust_client_reports_a_rejected_migration_bundle_as_validation(
    daemon: &Daemon,
) -> TestResult<()> {
    let mut client = daemon.client();
    let apply = ApplyContractMigration::new(
        generate_contract_migration_operation_id()?,
        SENTINEL.to_vec(),
        SENTINEL.to_vec(),
        MigrationBundleHash::from_bytes([0x33; 32]),
    )?;
    let result = tokio::time::timeout(
        RPC_TIMEOUT,
        client.apply_contract_migration_with_retry(
            &apply,
            AttemptBudget::new(3).ok_or("nonzero attempt budget")?,
            &daemon.call_metadata(),
        ),
    )
    .await?;
    match result {
        Err(ClientError::Public(error)) => {
            if error.kind() != PublicErrorKind::Validation || error != structural_validation_error()
            {
                return Err(
                    format!("the client returned the wrong public error: {error:?}").into(),
                );
            }
        }
        Err(other) => {
            return Err(format!("the client did not report Validation: {other:?}").into());
        }
        Ok(_) => return Err("undecodable migration bundles were applied".into()),
    }
    daemon.assert_next_call_succeeds("rust client").await
}

// req: SVE-004
async fn structural_validation_errors_echo_no_request_bytes(daemon: &Daemon) -> TestResult<()> {
    let mut sentinel_execute = raw_length_delimited(1, &fresh_request_id()?);
    sentinel_execute.extend(raw_length_delimited(2, SENTINEL));
    sentinel_execute.extend(truncated_field(15));
    let mut sentinel_commit = raw_length_delimited(1, SENTINEL);
    sentinel_commit.extend(truncated_field(9));
    let cases = [
        ("/riffdb.v1.CommandService/Execute", sentinel_execute),
        ("/riffdb.v1.CommitService/GetCommit", sentinel_commit),
        (
            "/riffdb.v1.AdminService/ApplyContractMigration",
            undecodable_migration_request()?,
        ),
        (
            "/riffdb.v1.AdminService/CreateOfflineBackup",
            prost_bytes(&v1::CreateOfflineBackupRequest {
                request_id: vec![0; 16],
                operation_id: SENTINEL[..16].to_vec(),
                backup_name: String::from_utf8(SENTINEL.to_vec())?,
            }),
        ),
    ];
    let expected = structural_validation_details();
    let mut captured = Vec::new();
    for (path, body) in cases {
        if !contains(&body, SENTINEL) {
            return Err(format!("{path}: the request does not carry the sentinel").into());
        }
        let status = daemon
            .unary(path, body, daemon.authenticated_metadata())
            .await
            .err()
            .ok_or_else(|| format!("{path}: a sentinel-bearing request was accepted"))?;
        assert_structural_validation(path, &status)?;
        let message = status.message().as_bytes();
        if contains(message, SENTINEL) || contains(status.details(), SENTINEL) {
            return Err(format!("{path}: the rejection echoed request bytes").into());
        }
        if message.iter().any(u8::is_ascii_digit) {
            return Err(format!("{path}: grpc-message carries a number").into());
        }
        // Every rejection's details bytes are identical.
        if status.details() != expected.as_slice() {
            return Err(format!("{path}: the rejection details are not the fixed bytes").into());
        }
        captured = status.details().to_vec();
    }
    record_or_check_golden(&captured)
}

// req: SVE-006
async fn application_rpc_structural_rejection_keeps_the_application_envelope(
    daemon: &Daemon,
) -> TestResult<()> {
    let decoder = daemon
        .unary(
            "/riffdb.app.v1.ApplicationQueryService/ExecuteQuery",
            malformed_body(2),
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("a malformed application query was accepted")?;
    assert_application_invalid_request(
        "ExecuteQuery decoder",
        &decoder,
        ApplicationOperation::ExecuteQuery,
    )?;

    let conversion = daemon
        .unary(
            "/riffdb.app.v1.ApplicationQueryService/DescribeContract",
            prost_bytes(&app_v1::DescribeContractRequest {
                contract: None,
                request_id: vec![0; 16],
            }),
            daemon.authenticated_metadata(),
        )
        .await
        .err()
        .ok_or("a nil application request identity was accepted")?;
    assert_application_invalid_request(
        "DescribeContract conversion",
        &conversion,
        ApplicationOperation::DescribeContract,
    )?;
    daemon.assert_next_call_succeeds("application").await
}

fn assert_structural_validation(label: &str, status: &Status) -> TestResult<()> {
    if status.code() != Code::InvalidArgument {
        return Err(format!(
            "{label}: expected INVALID_ARGUMENT, got {:?}",
            status.code()
        )
        .into());
    }
    if status.message() != VALIDATION_MESSAGE {
        return Err(format!("{label}: unexpected grpc-message {:?}", status.message()).into());
    }
    let error = riffdb_proto::decode_public_error(status.details())
        .map_err(|_| format!("{label}: the rejection carries no checked PublicError details"))?;
    if error.kind() != PublicErrorKind::Validation {
        return Err(format!("{label}: expected Validation, got {:?}", error.kind()).into());
    }
    let PublicErrorDetails::Validation(issues) = error.details() else {
        return Err(format!("{label}: Validation carries no issues").into());
    };
    let issues = issues.as_slice();
    if issues.len() != 1
        || issues[0].code() != ValidationCode::InvalidValue
        || !issues[0].path().segments().is_empty()
    {
        return Err(
            format!("{label}: expected one root InvalidValue issue, got {issues:?}").into(),
        );
    }
    if error != structural_validation_error() {
        return Err(format!("{label}: the validation error is not the fixed error").into());
    }
    Ok(())
}

fn assert_application_invalid_request(
    label: &str,
    status: &Status,
    operation: ApplicationOperation,
) -> TestResult<()> {
    let expected = ApplicationError::new(
        ApplicationErrorCode::InvalidRequest,
        operation,
        ApplicationErrorContext::empty(),
        None,
    );
    if status.code() != Code::InvalidArgument || status.message() != expected.safe_message() {
        return Err(format!(
            "{label}: expected the application InvalidRequest status, got {:?} {:?}",
            status.code(),
            status.message()
        )
        .into());
    }
    if status.details() != riffdb_proto::encode_application_error(&expected).as_slice() {
        return Err(format!("{label}: the application envelope bytes changed").into());
    }
    Ok(())
}

fn assert_unauthenticated(label: &str, status: &Status) -> TestResult<()> {
    if status.code() != Code::Unauthenticated {
        return Err(format!(
            "{label}: expected UNAUTHENTICATED, got {:?} {:?}",
            status.code(),
            status.message()
        )
        .into());
    }
    if !status.details().is_empty() {
        return Err(format!("{label}: UNAUTHENTICATED carries details").into());
    }
    if status.message() != UNAUTHENTICATED_MESSAGE {
        return Err(format!("{label}: unexpected grpc-message {:?}", status.message()).into());
    }
    Ok(())
}

fn assert_storage_unavailable(label: &str, status: &Status) -> TestResult<()> {
    if status.code() != Code::Unavailable {
        return Err(format!(
            "{label}: expected UNAVAILABLE, got {:?} {:?}",
            status.code(),
            status.message()
        )
        .into());
    }
    let error = riffdb_proto::decode_public_error(status.details())
        .map_err(|_| format!("{label}: UNAVAILABLE carries no checked PublicError"))?;
    if error.kind() != PublicErrorKind::StorageUnavailable {
        return Err(format!(
            "{label}: expected StorageUnavailable, got {:?}",
            error.kind()
        )
        .into());
    }
    Ok(())
}

fn database_metadata() -> tonic::metadata::MetadataMap {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(
        riffdb_proto::DATABASE_METADATA_KEY,
        MetadataValue::from_static("default"),
    );
    metadata
}

/// A syntactically plausible bearer that no capability was issued for.
fn bogus_bearer_metadata() -> tonic::metadata::MetadataMap {
    let mut metadata = database_metadata();
    let mut authorization: MetadataValue<_> = format!("Bearer {}", "A".repeat(43))
        .parse()
        .expect("ASCII bearer header");
    authorization.set_sensitive(true);
    metadata.insert("authorization", authorization);
    metadata
}

fn consume_event_stream_request(
    maximum_wait_nanos: u64,
) -> TestResult<v1::ConsumeEventStreamRequest> {
    Ok(v1::ConsumeEventStreamRequest {
        request_id: fresh_request_id()?,
        selection: Some(v1::EventConsumerSelection {
            reactive_module_hash: vec![0x5a; 32],
            operation_name: "Watched".to_owned(),
            parameters: Vec::new(),
            consumer_name: "structural-validation".to_owned(),
        }),
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 30,
        maximum_wait_nanos,
        progress_cursor: Vec::new(),
    })
}

fn structural_validation_error() -> PublicError {
    PublicError::validation(ValidationIssues::one(ValidationIssue::new(
        ValidationCode::InvalidValue,
        ValidationPath::root(),
    )))
}

fn structural_validation_details() -> Vec<u8> {
    prost::Message::encode_to_vec(&riffdb_proto::public_error_to_proto(
        &structural_validation_error(),
    ))
}

/// Writes the golden vectors when asked, and otherwise requires the daemon's
/// bytes to equal them exactly.
fn record_or_check_golden(details: &[u8]) -> TestResult<()> {
    let rendered = format!(
        "{VECTORS_HEADER}sentinel\t{}\nvalidation_details\t{}\n",
        hex(SENTINEL),
        hex(details)
    );
    if std::env::var_os(UPDATE_VECTORS).is_some() {
        fs::write(VECTORS_PATH, rendered)?;
        return Ok(());
    }
    let golden = fs::read_to_string(VECTORS_PATH)?;
    if golden != rendered {
        return Err(format!(
            "the daemon's validation details differ from {VECTORS_PATH}; \
             rerun with {UPDATE_VECTORS}=1 only for an accepted change"
        )
        .into());
    }
    Ok(())
}

struct Daemon {
    channel: Channel,
    bearer: String,
    contract: app_v1::ContractSelector,
}

impl Daemon {
    async fn connect(port: u16, trust_root: &Path) -> TestResult<Self> {
        let channel = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))?
            .connect_timeout(Duration::from_secs(5))
            .timeout(RPC_TIMEOUT)
            .tls_config(
                ClientTlsConfig::new()
                    .domain_name("127.0.0.1")
                    .ca_certificate(Certificate::from_pem(fs::read(trust_root)?)),
            )?
            .connect()
            .await?;
        let credential =
            generate_bootstrap_credential(BOOTSTRAP_UNIX_MILLISECONDS, &SystemEntropy)?;
        let token = std::str::from_utf8(credential.token().expose_secret())?.to_owned();
        let mut client = RiffDbClient::from_channel(channel.clone());
        let bootstrap = BootstrapCallMetadata::new(TransportBootstrapCredential::new(&token)?)
            .with_database(DatabaseAlias::default_alias());
        tokio::time::timeout(
            RPC_TIMEOUT,
            client.create_bootstrap_capability(bootstrap_request(&credential)?, &bootstrap),
        )
        .await?
        .map_err(|error| format!("bootstrap capability: {error:?}"))?;
        let mut daemon = Self {
            channel,
            bearer: token,
            contract: app_v1::ContractSelector::default(),
        };
        let mut client = daemon.client();
        let deployed = tokio::time::timeout(
            RPC_TIMEOUT,
            client.deploy_contract(
                v1::DeployContractRequest {
                    request_id: fresh_request_id()?,
                    source: BUDGET_CONTRACT.to_owned(),
                    expected_active_version: None,
                    expected_active_bundle_hash: Vec::new(),
                    expected_candidate_bundle_hash: Vec::new(),
                    retire_serving_versions_before: None,
                },
                &daemon.call_metadata(),
            ),
        )
        .await?
        .map_err(|error| format!("contract deployment: {error:?}"))?;
        let Some(v1::deploy_contract_response::Result::Activated(active)) = deployed.result else {
            return Err("the budget contract was not activated".into());
        };
        daemon.contract = app_v1::ContractSelector {
            lineage: active.contract_lineage,
            version: active.contract_version,
            bundle_hash: active.bundle_hash,
        };
        Ok(daemon)
    }

    fn client(&self) -> RiffDbClient {
        RiffDbClient::from_channel(self.channel.clone())
    }

    fn call_metadata(&self) -> CallMetadata {
        CallMetadata::authenticated(
            BearerCredential::new(&self.bearer).expect("retained bearer credential"),
        )
        .with_database(DatabaseAlias::default_alias())
    }

    fn authenticated_metadata(&self) -> tonic::metadata::MetadataMap {
        let mut metadata = tonic::metadata::MetadataMap::new();
        let mut authorization: MetadataValue<_> = format!("Bearer {}", self.bearer)
            .parse()
            .expect("ASCII bearer header");
        authorization.set_sensitive(true);
        metadata.insert("authorization", authorization);
        metadata.insert(
            riffdb_proto::DATABASE_METADATA_KEY,
            MetadataValue::from_static("default"),
        );
        metadata
    }

    async fn unary(
        &self,
        path: &'static str,
        body: Vec<u8>,
        metadata: tonic::metadata::MetadataMap,
    ) -> Result<Vec<u8>, Status> {
        let mut client = Grpc::new(self.channel.clone());
        client
            .ready()
            .await
            .map_err(|_| Status::unavailable("raw client not ready"))?;
        let mut request = Request::new(body);
        *request.metadata_mut() = metadata;
        let call = client.unary(request, PathAndQuery::from_static(path), RawCodec);
        match tokio::time::timeout(RPC_TIMEOUT, call).await {
            Ok(result) => result.map(tonic::Response::into_inner),
            Err(_) => Err(Status::deadline_exceeded("raw call timed out")),
        }
    }

    async fn server_streaming(
        &self,
        path: &'static str,
        body: Vec<u8>,
        metadata: tonic::metadata::MetadataMap,
    ) -> Result<(), Status> {
        let mut client = Grpc::new(self.channel.clone());
        client
            .ready()
            .await
            .map_err(|_| Status::unavailable("raw client not ready"))?;
        let mut request = Request::new(body);
        *request.metadata_mut() = metadata;
        let call = client.server_streaming(request, PathAndQuery::from_static(path), RawCodec);
        match tokio::time::timeout(RPC_TIMEOUT, call).await {
            Ok(result) => result.map(|_| ()),
            Err(_) => Err(Status::deadline_exceeded("raw call timed out")),
        }
    }

    /// Sends `messages` and half-closes, then collects responses until the
    /// stream ends or fails.
    async fn bidi_streaming(
        &self,
        path: &'static str,
        messages: Vec<Vec<u8>>,
        metadata: tonic::metadata::MetadataMap,
    ) -> (Vec<Vec<u8>>, Option<Status>) {
        let mut client = Grpc::new(self.channel.clone());
        if client.ready().await.is_err() {
            return (
                Vec::new(),
                Some(Status::unavailable("raw client not ready")),
            );
        }
        let mut request = Request::new(tonic::codegen::tokio_stream::iter(messages));
        *request.metadata_mut() = metadata;
        let exchange = async {
            let mut responses = Vec::new();
            let mut stream = match client
                .streaming(request, PathAndQuery::from_static(path), RawCodec)
                .await
            {
                Ok(response) => response.into_inner(),
                Err(status) => return (responses, Some(status)),
            };
            loop {
                match stream.message().await {
                    Ok(Some(message)) => responses.push(message),
                    Ok(None) => return (responses, None),
                    Err(status) => return (responses, Some(status)),
                }
            }
        };
        match tokio::time::timeout(RPC_TIMEOUT, exchange).await {
            Ok(outcome) => outcome,
            Err(_) => (
                Vec::new(),
                Some(Status::deadline_exceeded("raw call timed out")),
            ),
        }
    }

    /// The next valid call on the same connection succeeds.
    async fn assert_next_call_succeeds(&self, label: &str) -> TestResult<()> {
        let body = prost_bytes(&v1::HealthRequest {
            request_id: Some(fresh_request_id()?),
        });
        let response = self
            .unary(
                "/riffdb.v1.AdminService/Health",
                body,
                self.authenticated_metadata(),
            )
            .await
            .map_err(|status| format!("{label}: the next valid call failed: {status:?}"))?;
        let health = <v1::HealthResponse as prost::Message>::decode(response.as_slice())?;
        if health.result.is_none() {
            return Err(format!("{label}: the next valid call returned no health").into());
        }
        Ok(())
    }
}

fn bootstrap_request(
    credential: &RetainedBootstrapCredential,
) -> TestResult<v1::CreateCapabilityRequest> {
    use v1::capability_permission::Permission;

    Ok(v1::CreateCapabilityRequest {
        request_id: fresh_request_id()?,
        mode: v1::CapabilityCreateMode::Bootstrap as i32,
        capability_id: credential.capability_id().into_bytes().to_vec(),
        principal_id: "structural-validation-maintainer".to_owned(),
        actor_kind: v1::ActorKind::Human as i32,
        requested_lifetime_seconds: 3_600,
        audiences: vec![AUDIENCE.to_owned()],
        grant: Some(v1::CapabilityGrant {
            tenant_scope: Some(v1::TenantScope {
                scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
            }),
            partition_scope: Some(v1::PartitionScope {
                scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
            }),
            // Canonical order: ascending permission field number.
            permissions: vec![
                v1::CapabilityPermission {
                    permission: Some(Permission::ReadContract(v1::Unit {})),
                },
                v1::CapabilityPermission {
                    permission: Some(Permission::DeployContract(v1::Unit {})),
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
    })
}

fn undecodable_migration_request() -> TestResult<Vec<u8>> {
    let operation_id: ContractMigrationOperationId = generate_contract_migration_operation_id()?;
    Ok(prost_bytes(&v1::ApplyContractMigrationRequest {
        request_id: fresh_request_id()?,
        operation_id: operation_id.into_bytes().to_vec(),
        candidate_bundle: SENTINEL.to_vec(),
        migration_bundle: SENTINEL.to_vec(),
        confirmation: v1::ContractMigrationApplyConfirmation::AllowApplyContractMigration as i32,
        confirmed_migration_hash: vec![0x33; 32],
        offline: false,
    }))
}

/// A body with one sentinel-bearing field followed by a length-delimited field
/// whose declared length runs past the end of the message.
fn malformed_body(sentinel_field: usize) -> Vec<u8> {
    let mut body = raw_length_delimited(sentinel_field, SENTINEL);
    body.extend(truncated_field(14));
    body
}

fn truncated_field(field_number: usize) -> Vec<u8> {
    let mut field = raw_varint((field_number << 3) | 2);
    field.extend(raw_varint(0x7f));
    field.push(0x01);
    field
}

fn raw_varint(mut value: usize) -> Vec<u8> {
    let mut encoded = Vec::new();
    loop {
        let byte = u8::try_from(value & 0x7f).expect("seven-bit varint chunk");
        value >>= 7;
        if value == 0 {
            encoded.push(byte);
            return encoded;
        }
        encoded.push(byte | 0x80);
    }
}

fn raw_length_delimited(field_number: usize, payload: &[u8]) -> Vec<u8> {
    let mut encoded = raw_varint((field_number << 3) | 2);
    encoded.extend(raw_varint(payload.len()));
    encoded.extend_from_slice(payload);
    encoded
}

fn prost_bytes(message: &impl prost::Message) -> Vec<u8> {
    message.encode_to_vec()
}

fn fresh_request_id() -> TestResult<Vec<u8>> {
    Ok(generate_request_id()?.into_bytes().to_vec())
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

/// Sends caller-supplied bytes unmodified and returns response bytes unparsed.
struct RawCodec;

struct RawEncoder;

struct RawDecoder;

impl Codec for RawCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = RawEncoder;
    type Decoder = RawDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawDecoder
    }
}

impl Encoder for RawEncoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, destination: &mut EncodeBuf<'_>) -> Result<(), Status> {
        use prost::bytes::BufMut as _;
        destination.put_slice(&item);
        Ok(())
    }
}

impl Decoder for RawDecoder {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, source: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Status> {
        use prost::bytes::Buf as _;
        Ok(Some(source.copy_to_bytes(source.remaining()).to_vec()))
    }
}

fn child_specification(config: PathBuf) -> TestResult<ChildProcessSpec> {
    Ok(ChildProcessSpec::new(std::env::current_exe()?)?
        .clear_environment()
        .arg("--projections-root")?
        .arg(config.with_extension("projections").into_os_string())?
        .arg("--config")?
        .arg(config.into_os_string())?
        .env(CHILD_MODE, "1")?)
}

fn reserve_loopback_port() -> TestResult<u16> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    Ok(listener.local_addr()?.port())
}

struct TestRoot(PathBuf);

impl TestRoot {
    fn new() -> TestResult<Self> {
        let unique = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let root = riffdb_testkit::scratch::test_data_root(
            "structural-validation-tests",
            std::env::current_dir()?
                .join("target")
                .join("structural-validation-tests"),
        )
        .join(format!("{}-{unique}", std::process::id()));
        fs::create_dir_all(&root)?;
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
        Ok(Self(root))
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn write_protected(&self, name: &str, bytes: &[u8], mode: u32) -> TestResult<PathBuf> {
        let path = self.0.join(name);
        fs::write(&path, bytes)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
        Ok(path)
    }

    fn write_daemon_config(&self, port: u16) -> TestResult<PathBuf> {
        let certificate = self.write_protected(
            "server.pem",
            include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-cert.pem"),
            0o444,
        )?;
        let private_key = self.write_protected(
            "server.key",
            include_bytes!("../../crates/riffdb-server/tests/fixtures/localhost-key.pem"),
            0o600,
        )?;
        self.write_protected(
            "ca.pem",
            include_bytes!("../../crates/riffdb-server/tests/fixtures/test-ca.pem"),
            0o444,
        )?;
        let capability_keys = self.write_protected("capability.keys", CAPABILITY_KEYS, 0o600)?;
        let idempotency_keys = self.write_protected("idempotency.keys", IDEMPOTENCY_KEYS, 0o600)?;
        let backup_root = self.0.join("backups");
        fs::create_dir(&backup_root)?;
        fs::set_permissions(&backup_root, fs::Permissions::from_mode(0o700))?;
        let config = self.0.join("riffdbd.toml");
        fs::write(
            &config,
            format!(
                "[server]\n\
                 database = {database:?}\n\
                 environment = \"structural-validation-test\"\n\
                 audience = \"{AUDIENCE}\"\n\
                 capability_keys = {capability_keys:?}\n\
                 idempotency_keys = {idempotency_keys:?}\n\
                 \n\
                 [server.application_listener]\n\
                 mode = \"direct_tls\"\n\
                 listen = \"127.0.0.1:{port}\"\n\
                 public_endpoint = \"https://127.0.0.1:{port}\"\n\
                 certificate_chain = {certificate:?}\n\
                 private_key = {private_key:?}\n\
                 \n\
                 [maintenance]\n\
                 backup_root = {backup_root:?}\n",
                database = self.0.join("riffdb.redb"),
            ),
        )?;
        Ok(config)
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
