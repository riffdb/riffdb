#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-process direct-TLS and downgrade acceptance for WP-553.

use std::error::Error;
use std::fs;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::num::NonZeroU32;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use riffdb_client_rust::{CallMetadata, DatabaseAlias, RiffDbClient, v1};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_testkit_server::process::{ChildProcessController, ChildProcessSpec};

const CHILD_MODE: &str = "RIFFDB_REMOTE_INGRESS_CHILD";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";
const START_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
const CAPABILITY_KEYS: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEYS: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

static NEXT_ROOT: AtomicU64 = AtomicU64::new(1);

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn main() -> ExitCode {
    if std::env::var_os(CHILD_MODE).is_some() {
        return riffdb_server::riffdbd_main();
    }
    match direct_tls_real_process_acceptance() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("remote ingress acceptance failed: {error}");
            ExitCode::FAILURE
        }
    }
}

// req: NET-001, NET-002, NET-003
fn direct_tls_real_process_acceptance() -> TestResult<()> {
    eprintln!("remote-ingress phase=fixture");
    let root = TestRoot::new()?;
    let port = reserve_loopback_port()?;
    let certificate = root.write_protected(
        "server.pem",
        include_bytes!("../crates/riffdb-server/tests/fixtures/localhost-cert.pem"),
        0o444,
    )?;
    let private_key = root.write_protected(
        "server.key",
        include_bytes!("../crates/riffdb-server/tests/fixtures/localhost-key.pem"),
        0o600,
    )?;
    let trust_root = root.write_protected(
        "ca.pem",
        include_bytes!("../crates/riffdb-server/tests/fixtures/test-ca.pem"),
        0o444,
    )?;
    let capability_keys = root.write_protected("capability.keys", CAPABILITY_KEYS, 0o600)?;
    let idempotency_keys = root.write_protected("idempotency.keys", IDEMPOTENCY_KEYS, 0o600)?;
    let backup_root = root.path().join("backups");
    fs::create_dir(&backup_root)?;
    fs::set_permissions(&backup_root, fs::Permissions::from_mode(0o700))?;
    let database = root.path().join("riffdb.redb");
    let mismatched = root.path().join("mismatched.toml");
    write_server_config(
        &mismatched,
        ServerConfigPaths {
            database: &database,
            capability_keys: &capability_keys,
            idempotency_keys: &idempotency_keys,
            certificate: &certificate,
            private_key: &private_key,
            backup_root: &backup_root,
        },
        port,
        "127.0.0.2",
    )?;
    let mut rejected = ChildProcessController::spawn(&child_specification(mismatched)?)?;
    eprintln!("remote-ingress phase=prebind-rejection");
    let rejected_exit = rejected.wait_for_exit(START_TIMEOUT)?;
    if rejected_exit.status.success() || rejected_exit.output.stdout_bytes != 0 {
        return Err("mismatched certificate identity did not fail before readiness".into());
    }
    let pre_bind_probe = TcpListener::bind(("127.0.0.1", port))?;
    drop(pre_bind_probe);

    let config = root.path().join("riffdbd.toml");
    write_server_config(
        &config,
        ServerConfigPaths {
            database: &database,
            capability_keys: &capability_keys,
            idempotency_keys: &idempotency_keys,
            certificate: &certificate,
            private_key: &private_key,
            backup_root: &backup_root,
        },
        port,
        "127.0.0.1",
    )?;
    let http_port = reserve_loopback_port()?;
    let configured = fs::read_to_string(&config)?.replace(
        "[server]\n",
        &format!("[server]\nhttp_listen = \"127.0.0.1:{http_port}\"\n"),
    );
    fs::write(&config, configured)?;

    let specification = child_specification(config)?;
    let mut process = ChildProcessController::spawn(&specification)?;
    eprintln!("remote-ingress phase=start-valid");
    let readiness = process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
    if readiness != format!("{READY_PREFIX}127.0.0.1:{port}") {
        return Err("direct-TLS daemon published an unexpected endpoint".into());
    }
    eprintln!("remote-ingress phase=downgrade");
    assert_cleartext_downgrade_rejected(port)?;
    assert_http_authentication_hides_database_aliases(http_port)?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let tls = tls_client_config(port, trust_root.clone())?;
        let mut client = connect_after_permit_release(&tls).await?;
        eprintln!("remote-ingress phase=verified");
        let health = client
            .health(
                v1::HealthRequest { request_id: None },
                &CallMetadata::default(),
            )
            .await?;
        let Some(v1::health_response::Result::PreBootstrap(liveness)) = health.result else {
            return Err("verified TLS did not reach the payload-free liveness service".into());
        };
        if liveness.lifecycle != v1::PreBootstrapLifecycle::Unspecified as i32
            || !liveness.liveness
            || liveness.readiness
            || !health.database_alias.is_empty()
            || !health.authentication_audience.is_empty()
        {
            return Err("unauthenticated TLS liveness disclosed readiness identity".into());
        }
        let selected = CallMetadata::default().with_database(DatabaseAlias::default_alias());
        if client
            .health(v1::HealthRequest { request_id: None }, &selected)
            .await
            .is_ok()
        {
            return Err("unauthenticated liveness accepted a database selector".into());
        }

        if matches!(
            tokio::time::timeout(
                Duration::from_secs(4),
                RiffDbClient::connect_verified_tls(&tls)
            )
            .await,
            Ok(Ok(_))
        ) {
            return Err("connection ceiling admitted a second live connection".into());
        }
        eprintln!("remote-ingress phase=saturated");
        drop(client);

        let invalid = root.path().join("invalid-server.pem");
        fs::write(&invalid, b"not a certificate\n")?;
        fs::set_permissions(&invalid, fs::Permissions::from_mode(0o444))?;
        fs::rename(&invalid, &certificate)?;
        let retained = connect_after_permit_release(&tls).await?;
        eprintln!("remote-ingress phase=retained-last-good");
        drop(retained);

        let restored = root.path().join("restored-server.pem");
        fs::write(
            &restored,
            include_bytes!("../crates/riffdb-server/tests/fixtures/localhost-cert.pem"),
        )?;
        fs::set_permissions(&restored, fs::Permissions::from_mode(0o444))?;
        fs::rename(&restored, &certificate)?;
        let restored = connect_after_permit_release(&tls).await?;
        eprintln!("remote-ingress phase=restored");
        drop(restored);
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    })?;

    eprintln!("remote-ingress phase=shutdown");
    let exit = process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
    if !exit.status.success() {
        return Err("direct-TLS daemon did not drain cleanly".into());
    }

    let auto_config = root.path().join("auto-tls.toml");
    let issued_certificate = root.path().join("auto-server.pem");
    let issued_key = root.path().join("auto-server.key");
    let issued_ca = root.path().join("auto-ca.pem");
    let issued_ca_key = root.path().join("auto-ca.key");
    write_server_config(
        &auto_config,
        ServerConfigPaths {
            database: &database,
            capability_keys: &capability_keys,
            idempotency_keys: &idempotency_keys,
            certificate: &issued_certificate,
            private_key: &issued_key,
            backup_root: &backup_root,
        },
        port,
        "127.0.0.1",
    )?;
    let configured = fs::read_to_string(&auto_config)?.replace(
        "[server.application_listener.bounds]",
        &format!(
            "auto_issue = true\nclient_ca_certificate = {trust_root:?}\nca_certificate = {issued_ca:?}\nca_private_key = {issued_ca_key:?}\n\n[server.application_listener.bounds]"
        ),
    );
    fs::write(&auto_config, configured)?;
    let original_client_ca = fs::read(&trust_root)?;
    let mut issued_process =
        ChildProcessController::spawn(&child_specification(auto_config.clone())?)?;
    issued_process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
    assert!(issued_certificate.is_file());
    assert!(
        fs::read(&trust_root)? == original_client_ca,
        "server certificate issuance modified the operator's client CA"
    );
    assert!(
        issued_process
            .shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?
            .status
            .success()
    );

    // F-189: an issued leaf whose CA has gone missing is not a first issuance.
    // Start-up must fail closed instead of minting a replacement CA that no
    // pinned client trusts.
    eprintln!("remote-ingress phase=auto-issue-ca-missing");
    let leaf_before = fs::read(&issued_certificate)?;
    fs::remove_file(&issued_ca)?;
    fs::remove_file(&issued_ca_key)?;
    let key_before = fs::read(&issued_key)?;
    let orphaned = orphaned_start_up(&auto_config)?;
    assert_ca_missing_refusal(&orphaned, "a leaf with neither CA file")?;
    // The daemon's own outcome: it failed before minting anything, so neither
    // CA file exists and the leaf it found is unchanged.
    assert!(
        !issued_ca.exists() && !issued_ca_key.exists(),
        "start-up minted a replacement CA under an existing leaf"
    );
    assert!(
        fs::read(&issued_certificate)? == leaf_before && fs::read(&issued_key)? == key_before,
        "the orphaned leaf must be left untouched"
    );

    // One CA file alone is the same condition, with or without the other.
    let ca_only = fs::read(&trust_root)?;
    fs::write(&issued_ca, &ca_only)?;
    let half = orphaned_start_up(&auto_config)?;
    assert_ca_missing_refusal(&half, "a CA certificate without its key")?;
    assert!(
        !issued_ca_key.exists(),
        "no CA key may be minted beside a lone CA certificate"
    );
    assert!(
        fs::read(&issued_ca)? == ca_only,
        "the lone CA certificate must be left untouched"
    );
    assert!(
        fs::read(&issued_certificate)? == leaf_before && fs::read(&issued_key)? == key_before,
        "the orphaned leaf must be left untouched"
    );
    fs::remove_file(&issued_ca)?;

    // The documented operator procedure: remove the leaf and the CA together.
    // That is a first issuance again, with a new CA for clients to re-pin.
    fs::remove_file(&issued_certificate)?;
    fs::remove_file(&issued_key)?;
    let mut reissued = ChildProcessController::spawn(&child_specification(auto_config)?)?;
    reissued.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;
    assert!(issued_ca.is_file() && issued_ca_key.is_file() && issued_certificate.is_file());
    assert!(
        fs::read(&issued_certificate)? != leaf_before,
        "re-issuance must produce a new leaf under the new CA"
    );
    assert!(
        fs::read(&trust_root)? == original_client_ca,
        "re-issuance modified the operator's client CA"
    );
    assert!(
        reissued
            .shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?
            .status
            .success()
    );

    eprintln!("remote-ingress phase=tls-rotation-graceful-drain");
    assert_active_client_survives_tls_leaf_rotation_without_connection_abort(
        &root,
        &database,
        &capability_keys,
        &idempotency_keys,
        &backup_root,
    )?;

    eprintln!("remote-ingress phase=complete");
    Ok(())
}

// req: NET-007
fn assert_active_client_survives_tls_leaf_rotation_without_connection_abort(
    root: &TestRoot,
    database: &Path,
    capability_keys: &Path,
    idempotency_keys: &Path,
    backup_root: &Path,
) -> TestResult<()> {
    let port = reserve_loopback_port()?;
    let endpoint = CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.1:{port}"))?;
    let rng = riffdb_config::SystemRandom::new();
    let initial = riffdb_config::issue_tls_bundle(&rng, &endpoint, 30, false)?;
    let ca_pem = root.write_protected(
        "rot-ca.pem",
        initial.ca().certificate_pem().as_bytes(),
        0o444,
    )?;
    let server_pem = root.write_protected(
        "rot-server.pem",
        initial.server().certificate_pem().as_bytes(),
        0o444,
    )?;
    let server_key = root.write_protected(
        "rot-server.key",
        initial.server().private_key_pem().as_bytes(),
        0o600,
    )?;
    let config = root.path().join("rot-tls.toml");
    fs::write(
        &config,
        format!(
            "[server]\n\
             database = {database:?}\n\
             environment = \"remote-ingress-test\"\n\
             audience = \"riffdb-application-test\"\n\
             capability_keys = {capability_keys:?}\n\
             idempotency_keys = {idempotency_keys:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"direct_tls\"\n\
             listen = \"127.0.0.1:{port}\"\n\
             public_endpoint = \"https://127.0.0.1:{port}\"\n\
             certificate_chain = {server_pem:?}\n\
             private_key = {server_key:?}\n\
             \n\
             [server.application_listener.bounds]\n\
             max_connections = 16\n\
             handshake_timeout_seconds = 5\n\
             drain_timeout_seconds = 1\n\
             \n\
             [maintenance]\n\
             backup_root = {backup_root:?}\n"
        ),
    )?;
    let mut process = ChildProcessController::spawn(&child_specification(config)?)?;
    process.wait_for_readiness(READY_PREFIX, START_TIMEOUT)?;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let run_result = runtime.block_on(async {
        let tls = tls_client_config(port, ca_pem.clone())?;
        let mut client = RiffDbClient::connect_verified_tls(&tls).await?;
        let _ = client
            .health(
                v1::HealthRequest { request_id: None },
                &CallMetadata::default(),
            )
            .await?;

        // Rotate the leaf certificate under the same CA while `client` stays live.
        let renewed = riffdb_config::reissue_leaf_bundle_from_ca_pem(
            &rng,
            initial.ca().certificate_pem(),
            initial.ca().private_key_pem(),
            &endpoint,
            30,
            false,
        )?;
        let staged_key = root.write_protected(
            "rot-server.renew.key",
            renewed.server().private_key_pem().as_bytes(),
            0o600,
        )?;
        let staged_pem = root.write_protected(
            "rot-server.renew.pem",
            renewed.server().certificate_pem().as_bytes(),
            0o444,
        )?;
        fs::rename(&staged_key, &server_key)?;
        fs::rename(&staged_pem, &server_pem)?;

        // Trigger TLS file reload via a fresh probe handshake, then keep issuing
        // continuous RPCs on the pre-rotation `client` well past `drain_timeout` (1 s).
        let mut probe = RiffDbClient::connect_verified_tls(&tls).await?;
        let _ = probe
            .health(
                v1::HealthRequest { request_id: None },
                &CallMetadata::default(),
            )
            .await?;
        drop(probe);

        let deadline = std::time::Instant::now() + Duration::from_millis(2_500);
        let mut calls = 0_u32;
        while std::time::Instant::now() < deadline {
            calls += 1;
            client
                .health(
                    v1::HealthRequest { request_id: None },
                    &CallMetadata::default(),
                )
                .await
                .map_err(|error| {
                    format!("active client RPC #{calls} failed during TLS leaf rotation: {error}")
                })?;
        }
        assert!(calls >= 20, "expected continuous RPCs across drain_timeout");
        Ok::<(), Box<dyn Error + Send + Sync>>(())
    });

    let exit = process.shutdown_cleanly(b"shutdown\n", STOP_TIMEOUT)?;
    run_result?;
    if !exit.status.success() {
        return Err("rotated direct-TLS daemon did not drain cleanly".into());
    }
    Ok(())
}

// req: SEC-001, NET-006
fn assert_http_authentication_hides_database_aliases(port: u16) -> TestResult<()> {
    let invalid_token = "x".repeat(riffdb_auth::CAPABILITY_TOKEN_TEXT_BYTES);
    for alias in ["default", "absent"] {
        for path in [
            format!("/v1/databases/{alias}/outcomes/example"),
            format!("/v1/health?database={alias}"),
        ] {
            let mut stream = TcpStream::connect_timeout(
                &format!("127.0.0.1:{port}").parse()?,
                Duration::from_secs(2),
            )?;
            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
            stream.set_write_timeout(Some(Duration::from_secs(2)))?;
            write!(
                stream,
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {invalid_token}\r\n\r\n"
            )?;
            let mut response = String::new();
            stream.take(2_048).read_to_string(&mut response)?;
            assert!(
                response.starts_with("HTTP/1.1 401 "),
                "a rejected credential disclosed the route: {path} {response}"
            );
            assert!(response.contains("\"code\":\"unauthenticated\""));
        }
    }
    Ok(())
}

fn assert_cleartext_downgrade_rejected(port: u16) -> TestResult<()> {
    let address = format!("127.0.0.1:{port}").parse()?;
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(2))?;
    stream.set_read_timeout(Some(Duration::from_secs(4)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    stream.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")?;
    stream.shutdown(Shutdown::Write)?;
    let mut response = [0_u8; 32];
    match stream.read(&mut response) {
        Ok(0) => Ok(()),
        Ok(read) if response[..read].first() == Some(&21) => Ok(()),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::UnexpectedEof
            ) =>
        {
            Ok(())
        }
        Ok(_) | Err(_) => Err("direct-TLS listener emitted a cleartext protocol response".into()),
    }
}

async fn connect_after_permit_release(
    config: &TlsClientConfig,
) -> Result<RiffDbClient, Box<dyn Error + Send + Sync>> {
    for _ in 0..4 {
        match tokio::time::timeout(
            Duration::from_secs(4),
            RiffDbClient::connect_verified_tls(config),
        )
        .await
        {
            Ok(Ok(client)) => return Ok(client),
            Ok(Err(_)) | Err(_) => tokio::task::yield_now().await,
        }
    }
    Err("connection permit was not released within the bounded retry budget".into())
}

struct ServerConfigPaths<'a> {
    database: &'a Path,
    capability_keys: &'a Path,
    idempotency_keys: &'a Path,
    certificate: &'a Path,
    private_key: &'a Path,
    backup_root: &'a Path,
}

fn write_server_config(
    destination: &Path,
    paths: ServerConfigPaths<'_>,
    port: u16,
    public_identity: &str,
) -> TestResult<()> {
    fs::write(
        destination,
        format!(
            "[server]\n\
             database = {database:?}\n\
             environment = \"remote-ingress-test\"\n\
             audience = \"riffdb-application-test\"\n\
             capability_keys = {capability_keys:?}\n\
             idempotency_keys = {idempotency_keys:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"direct_tls\"\n\
             listen = \"127.0.0.1:{port}\"\n\
             public_endpoint = \"https://{public_identity}:{port}\"\n\
             certificate_chain = {certificate:?}\n\
             private_key = {private_key:?}\n\
             \n\
             [server.application_listener.bounds]\n\
             max_connections = 1\n\
             handshake_timeout_seconds = 2\n\
             \n\
             [maintenance]\n\
             backup_root = {backup_root:?}\n",
            database = paths.database,
            capability_keys = paths.capability_keys,
            idempotency_keys = paths.idempotency_keys,
            certificate = paths.certificate,
            private_key = paths.private_key,
            backup_root = paths.backup_root,
        ),
    )?;
    Ok(())
}

/// Runs the daemon to its start-up refusal, keeping its diagnostics. The child
/// controller drains stderr without interpreting it, so this leg runs the same
/// executable directly.
///
/// The refusal is bounded by `START_TIMEOUT`: a daemon that wrongly starts
/// serves until it is stopped, so it is killed and reported as a failure
/// instead of being waited on.
/// The daemon refused start-up itself with the typed `F-189` kind: it exited
/// with the failure status, never announced readiness, and named the kind.
fn assert_ca_missing_refusal(output: &std::process::Output, case: &str) -> TestResult<()> {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.code() != Some(1) {
        return Err(format!(
            "{case}: start-up must exit with the failure status, got {}",
            output.status
        )
        .into());
    }
    if stdout.contains(READY_PREFIX) {
        return Err(format!("{case}: the daemon announced readiness before refusing").into());
    }
    // The lifecycle failure record carries the closed kind as its cause.
    if !stderr.lines().any(|line| {
        line.contains("RDB-LOG-0004") && line.contains(r#"{"cause":"tls_auto_issue_ca_missing"}"#)
    }) {
        return Err(format!(
            "{case}: the refusal must name its typed failure kind, got stderr={stderr}"
        )
        .into());
    }
    Ok(())
}

fn orphaned_start_up(config: &Path) -> TestResult<std::process::Output> {
    let mut child = std::process::Command::new(std::env::current_exe()?)
        .env_clear()
        .arg("--projections-root")
        .arg(config.with_extension("projections"))
        .arg("--config")
        .arg(config)
        .env(CHILD_MODE, "1")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    // Both pipes reach end-of-file when the child exits, so draining them is
    // the exit signal as well as the diagnostics.
    let (drained, streams) = std::sync::mpsc::channel();
    let mut drains = Vec::new();
    if let Some(mut stdout) = child.stdout.take() {
        let drained = drained.clone();
        drains.push(std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = stdout.read_to_end(&mut bytes);
            let _ = drained.send((true, bytes));
        }));
    }
    if let Some(mut stderr) = child.stderr.take() {
        let drained = drained.clone();
        drains.push(std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = stderr.read_to_end(&mut bytes);
            let _ = drained.send((false, bytes));
        }));
    }
    drop(drained);
    let deadline = std::time::Instant::now() + START_TIMEOUT;
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    let mut timed_out = false;
    for _ in 0..drains.len() {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        match streams.recv_timeout(remaining) {
            Ok((true, bytes)) => stdout = bytes,
            Ok((false, bytes)) => stderr = bytes,
            Err(_) => {
                timed_out = true;
                break;
            }
        }
    }
    if timed_out {
        child.kill()?;
    }
    let status = child.wait()?;
    for drain in drains {
        drain.join().map_err(|_| "start-up output drain panicked")?;
    }
    if timed_out {
        return Err(format!(
            "the daemon did not refuse start-up within {START_TIMEOUT:?}; it was killed ({status})"
        )
        .into());
    }
    Ok(std::process::Output {
        status,
        stdout,
        stderr,
    })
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

fn tls_client_config(port: u16, trust_root: PathBuf) -> TestResult<TlsClientConfig> {
    Ok(TlsClientConfig::new(
        CanonicalHttpsEndpoint::parse(&format!("https://127.0.0.1:{port}"))?,
        ProtectedFilePath::new(trust_root)?,
        TlsServerIdentity::parse("127.0.0.1")?,
        Duration::from_secs(1),
        Duration::from_secs(30),
        NonZeroU32::new(1).ok_or("nonzero pool bound")?,
        NonZeroU32::new(64).ok_or("nonzero stream bound")?,
    )?)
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
            "remote-ingress-tests",
            std::env::current_dir()?
                .join("target")
                .join("remote-ingress-tests"),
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
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
