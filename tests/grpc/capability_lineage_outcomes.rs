#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]
// req: RAP-007, DRV-001, CTX-005

//! Public-boundary proofs (`OBL-0429-1`..`OBL-0429-5`) for `ADR-0429`:
//! stored outcomes and pending reservations belong to the committing
//! capability lineage.
//!
//! Every daemon runs under production durability (`RedbCommitProfile::Standard`
//! matching `CoordinatorDurability::Group`), with zero sleeps.

use std::error::Error;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, TcpListener};
use std::num::NonZeroU32;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use riffdb_auth::bootstrap_secret::SystemEntropy;
use riffdb_auth::{CapabilityDigestKeyProvider, issue_capability_token};
use riffdb_client_rust::{
    ApplicationEventConsumerPublicStatus, AttemptBudget, BearerCredential, CallMetadata,
    ClientError, DatabaseAlias, PublicErrorKind, RiffDbClient, StableApplicationClient,
    canonicalize_capability_permissions, generate_capability_id, generate_request_id,
    load_protected_bearer_credential,
};
use riffdb_config::{
    CanonicalHttpsEndpoint, ProtectedFilePath, TlsClientConfig, TlsServerIdentity,
};
use riffdb_proto::{app::v1 as app_v1, decode_public_message, v1};
use riffdb_storage_api::{
    AdmissionRepository, AdmissionRequestV1, AdmissionResultV1, AlphaFormatEpoch, AuditPrincipalV1,
    AuthoritativePointReader, BackupBuildMetadataV1, CapabilityAdministrationTransactionPort as _,
    CapabilityCreateAwaitingDecision as _, CapabilityCreateCandidateTransaction as _,
    CapabilityCreateCandidateV1, CapabilityCreateIntentV1, CapabilityCreateResult,
    CapabilityReader, DurableFormatIdentity, DurableFormatMarker, DurableFormatReaderVersion,
    DurableFormatWriter, EvidencePageLimit, IdempotencyLookupCandidatesV1,
    OfflineRestoreOverwritePolicyV1, OfflineRestorePersistencePort as _,
    PreEvaluationCommitContext, ReadableCapabilityDigestInventory, ReadableDigestKey,
    ReadableIdempotencyDigestInventory, StartupValidationInputs, StorageErrorKind, StoredOutcomeV1,
    StoredPendingAdmissionV1, StructuralEvidenceCursor, StructuralEvidenceOpen as _,
    StructuralEvidencePage, StructuralEvidenceSession as _, current_durable_format_fence_marker,
    encode_durable_format_marker, encode_durable_format_marker_v1,
};
use riffdb_storage_redb::{
    RedbOperationalPorts, RedbStore, durable_format_fence_marker_path, durable_format_marker_path,
};
use riffdb_ticketdesk::{
    CreateCommentInput, CreateOrganizationInput, CreateProjectInput, CreateTicketInput,
    CreateUserInput, TicketDeskClient, TicketPageParams, TicketPageResult, TriageTicketConsumer,
    TriageTicketParams,
};
use riffdb_types::{
    AggregateTypeId, CapabilityId, CommitSequence, DigestKeyId, PartitionKeyBuilder, RequestId,
    Timestamp, hash_partition_key,
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tonic_prost::prost::Message as _;

type TestResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

const LOOPBACK: Ipv4Addr = Ipv4Addr::LOCALHOST;
const AUDIENCE: &str = "riffdb-lineage-acceptance";
const ENVIRONMENT: &str = "development";
const KEY_HELD_DIAGNOSTIC: &str = "key_held_by_another_capability";
const READY_PREFIX: &str = "riffdbd-ready-v1\t";

const CAPABILITY_KEY_DOCUMENT: &[u8] = b"riffdb-capability-digest-keys-v1\n1:000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f\n";
const IDEMPOTENCY_KEY_DOCUMENT: &[u8] = b"riffdb-idempotency-digest-keys-v1\n1:202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f\n";

const LINEAGE_CONTRACT: &str = r#"
contract LineageOutcomes version 1 {
  entity Note {
    key (org_id: uuid, note_id: uuid)
    field owner_id: uuid
    field body: string<128>
    field secret secret_tag: string<64>
    index by_org (org_id, note_id)
  }

  event NoteWritten {
    partition_by (org_id)
    policy_anchor current Note(org_id: org_id, note_id: note_id)
    org_id: uuid
    note_id: uuid
  }

  aggregate Notes {
    root Note
    partition_by org_id
    conflict_key (org_id, note_id)
  }

  row policy NoteOwnership on Note {
    allow read when owner_id == principal.id
    allow create when owner_id == principal.id
    allow update when owner_id == principal.id
  }

  command WriteNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: uuid
    input owner_id: uuid
    input body: string<128>
    input secret_tag: string<64>
    idempotency_key request_key
    create Note(org_id, note_id) as note else AlreadyExists { note_id: note_id }
    set note.owner_id = owner_id
    set note.body = body
    set note.secret_tag = secret_tag
    emit NoteWritten { org_id: org_id, note_id: note_id }
    return Written { body: note.body }
  }

  command UpdateNote {
    input request_key: string<128>
    input org_id: uuid
    input note_id: uuid
    input body: string<128>
    idempotency_key request_key
    mutate Note(org_id, note_id) as note else Missing {}
    overwrite note.body = body
    return Updated { body: note.body }
  }
}
"#;

const LINEAGE_QUERY: &str = r#"
query NotesByOrg($org_id: Note.org_id) {
  many notes from Note where org_id == $org_id order by note_id asc take 16
  return Found { notes: notes { note_id body } }
  outcomes Found
}
"#;

const LINEAGE_REACTIVE: &str = r#"
reactive LineageNotesActivity version 1 {
  stream NoteStream($org_id: Note.org_id) {
    partition (org_id = $org_id);
    event NoteWritten select (org_id, note_id);
  }
}
"#;

const PRINCIPAL_A: &str = "018f0000-0000-7000-8000-000000000401";
const PRINCIPAL_B: &str = "018f0000-0000-7000-8000-000000000402";
const ROLE_HASH_BYTES: [u8; 32] = [0x5a; 32];

fn test_err(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(io::Error::other(message.into()))
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .to_path_buf()
}

fn uuid_bytes(seed: u32) -> [u8; 16] {
    let mut bytes = [0_u8; 16];
    bytes[0..6].copy_from_slice(&[0x01, 0x90, 0x00, 0x00, 0x00, 0x00]);
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes[12..16].copy_from_slice(&seed.to_be_bytes());
    bytes
}

fn uuid_string(seed: u32) -> String {
    let b = uuid_bytes(seed);
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0],
        b[1],
        b[2],
        b[3],
        b[4],
        b[5],
        b[6],
        b[7],
        b[8],
        b[9],
        b[10],
        b[11],
        b[12],
        b[13],
        b[14],
        b[15]
    )
}

fn parse_uuid_bytes(text: &str) -> TestResult<[u8; 16]> {
    let clean: String = text.chars().filter(|ch| *ch != '-').collect();
    if clean.len() != 32 {
        return Err(test_err(format!("invalid uuid hex length: {text}")));
    }
    let mut out = [0_u8; 16];
    for (idx, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&clean[idx * 2..idx * 2 + 2], 16)?;
    }
    Ok(out)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn write_mode(path: &Path, bytes: &[u8], mode: u32) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(mode)
        .open(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
}

fn reserve_ephemeral_port() -> io::Result<u16> {
    let listener = TcpListener::bind((LOOPBACK, 0))?;
    Ok(listener.local_addr()?.port())
}

fn is_replayed_response(response: &v1::ExecuteCommandResponse) -> bool {
    response.status == v1::execute_command_response::CompletionStatus::Replayed as i32
}

struct Binaries {
    riffdbd: PathBuf,
    riffdb: PathBuf,
    driverd: PathBuf,
    python_native: PathBuf,
}

impl Binaries {
    fn resolve() -> TestResult<Self> {
        let riffdbd = PathBuf::from(env!("CARGO_BIN_EXE_riffdbd"));
        let profile_dir = riffdbd
            .parent()
            .ok_or_else(|| test_err("CARGO_BIN_EXE_riffdbd has no parent"))?;
        let isolated = Path::new(env!("CARGO_TARGET_TMPDIR")).join("wp1029-bins");
        let mut bin_build_args: Vec<&'static str> = Vec::new();
        let mut build_python_native = false;

        let riffdb = if profile_dir.join("riffdb").is_file() {
            profile_dir.join("riffdb")
        } else {
            bin_build_args.extend(["-p", "riffdb-cli", "--bin", "riffdb"]);
            isolated.join("debug/riffdb")
        };
        let driverd = if profile_dir.join("riffdb-driverd").is_file() {
            profile_dir.join("riffdb-driverd")
        } else {
            bin_build_args.extend(["-p", "riffdb-driver-host", "--bin", "riffdb-driverd"]);
            isolated.join("debug/riffdb-driverd")
        };
        let native_name = if cfg!(target_os = "macos") {
            "lib_native.dylib"
        } else {
            "lib_native.so"
        };
        let python_native = if profile_dir.join(native_name).is_file() {
            profile_dir.join(native_name)
        } else {
            build_python_native = true;
            isolated.join("debug").join(native_name)
        };

        if !bin_build_args.is_empty() {
            let status = Command::new(env!("CARGO"))
                .current_dir(workspace_root())
                .args(["build", "--locked", "--quiet"])
                .args(&bin_build_args)
                .arg("--target-dir")
                .arg(&isolated)
                .status()?;
            if !status.success() {
                return Err(test_err("failed to build supporting binaries for WP-1029"));
            }
        }
        if build_python_native {
            let status = Command::new(env!("CARGO"))
                .current_dir(workspace_root())
                .args([
                    "build",
                    "--locked",
                    "--quiet",
                    "-p",
                    "riffdb-client-python-native",
                    "--lib",
                ])
                .arg("--target-dir")
                .arg(&isolated)
                .status()?;
            if !status.success() {
                return Err(test_err(
                    "failed to build riffdb-client-python-native for WP-1029",
                ));
            }
        }
        Ok(Self {
            riffdbd,
            riffdb,
            driverd,
            python_native,
        })
    }
}

struct DaemonProcess {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    stdout_join: Option<JoinHandle<()>>,
    stderr_join: Option<JoinHandle<String>>,
}

impl DaemonProcess {
    fn spawn(riffdbd: &Path, config_path: &Path) -> TestResult<(Self, String)> {
        let mut child = Command::new(riffdbd)
            .arg("--config")
            .arg(config_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let stdin = child.stdin.take().ok_or("missing riffdbd stdin")?;
        let stdout = child.stdout.take().ok_or("missing riffdbd stdout")?;
        let stderr = child.stderr.take().ok_or("missing riffdbd stderr")?;

        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let stdout_join = thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            let result = reader.read_line(&mut line).map(|_| line);
            let _ = ready_tx.send(result);
            let mut sink = [0_u8; 1024];
            while matches!(reader.read(&mut sink), Ok(n) if n > 0) {}
        });
        let stderr_join = thread::spawn(move || {
            let mut reader = BufReader::new(stderr);
            let mut retained = String::new();
            let mut line = String::new();
            while matches!(reader.read_line(&mut line), Ok(n) if n > 0) {
                if retained.len() < 16_384 {
                    retained.push_str(&line);
                }
                line.clear();
            }
            retained
        });

        let mut proc = Self {
            child: Some(child),
            stdin: Some(stdin),
            stdout_join: Some(stdout_join),
            stderr_join: Some(stderr_join),
        };
        let ready_line = ready_rx
            .recv_timeout(Duration::from_secs(30))
            .map_err(|_| test_err("timed out waiting for riffdbd readiness"))??;
        let Some(listen) = ready_line.trim_end().strip_prefix(READY_PREFIX) else {
            let stderr_text = proc.collect_failure_stderr();
            return Err(test_err(format!(
                "riffdbd failed to start (line={ready_line:?}): {stderr_text}"
            )));
        };
        Ok((proc, format!("https://{listen}")))
    }

    fn collect_failure_stderr(&mut self) -> String {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(join) = self.stdout_join.take() {
            let _ = join.join();
        }
        self.stderr_join
            .take()
            .and_then(|join| join.join().ok())
            .unwrap_or_default()
    }

    fn shutdown(&mut self) -> TestResult<()> {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"shutdown\n");
            let _ = stdin.flush();
        }
        if let Some(mut child) = self.child.take() {
            let status = child.wait()?;
            if !status.success() {
                let stderr_text = self
                    .stderr_join
                    .take()
                    .and_then(|join| join.join().ok())
                    .unwrap_or_default();
                return Err(test_err(format!(
                    "riffdbd exited non-zero ({status}): {stderr_text}"
                )));
            }
        }
        if let Some(join) = self.stdout_join.take() {
            let _ = join.join();
        }
        if let Some(join) = self.stderr_join.take() {
            let _ = join.join();
        }
        Ok(())
    }
}

impl Drop for DaemonProcess {
    fn drop(&mut self) {
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

struct DriverDaemon {
    child: Option<Child>,
}

impl DriverDaemon {
    fn spawn(driverd: &Path, config_path: &Path, socket_path: &Path) -> TestResult<Self> {
        let mut child = Command::new(driverd)
            .arg(config_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(15);
        while !socket_path.exists() {
            if let Some(status) = child.try_wait()? {
                let mut err_text = String::new();
                if let Some(mut stderr) = child.stderr.take() {
                    let _ = stderr.read_to_string(&mut err_text);
                }
                return Err(test_err(format!(
                    "riffdb-driverd exited early ({status}): {err_text}"
                )));
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return Err(test_err("timed out waiting for riffdb-driverd socket"));
            }
            thread::yield_now();
        }
        Ok(Self { child: Some(child) })
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for DriverDaemon {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Clone, Copy, Default)]
struct RawBytesCodec;

struct RawBytesEncoder;
struct RawBytesDecoder;

impl tonic::codec::Codec for RawBytesCodec {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = RawBytesEncoder;
    type Decoder = RawBytesDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        RawBytesEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        RawBytesDecoder
    }
}

impl tonic::codec::Encoder for RawBytesEncoder {
    type Item = Vec<u8>;
    type Error = tonic::Status;

    fn encode(
        &mut self,
        item: Self::Item,
        dst: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), Self::Error> {
        use tonic_prost::prost::bytes::BufMut as _;
        dst.put_slice(&item);
        Ok(())
    }
}

impl tonic::codec::Decoder for RawBytesDecoder {
    type Item = Vec<u8>;
    type Error = tonic::Status;

    fn decode(
        &mut self,
        src: &mut tonic::codec::DecodeBuf<'_>,
    ) -> Result<Option<Self::Item>, Self::Error> {
        use tonic_prost::prost::bytes::Buf as _;
        let remaining = src.remaining();
        let mut bytes = vec![0_u8; remaining];
        src.copy_to_slice(&mut bytes);
        Ok(Some(bytes))
    }
}

struct Harness {
    _scratch: riffdb_testkit::scratch::ScratchDir,
    root: PathBuf,
    bins: Binaries,
    database_path: PathBuf,
    server_config_path: PathBuf,
    ca_pem: PathBuf,
    endpoint: String,
    operator_config_path: PathBuf,
    operator_credential_path: PathBuf,
}

impl Harness {
    fn new(label: &str) -> TestResult<Self> {
        let scratch = riffdb_testkit::scratch::ScratchDir::new(label)?;
        let root = scratch.path().to_path_buf();
        let bins = Binaries::resolve()?;
        let port = reserve_ephemeral_port()?;
        let mcp_port = reserve_ephemeral_port()?;
        let endpoint = format!("https://{LOOPBACK}:{port}");

        let fixtures = workspace_root().join("crates/riffdb-server/tests/fixtures");
        let server_pem = root.join("server.pem");
        let server_key = root.join("server.key");
        let ca_pem = root.join("ca.pem");
        fs::copy(fixtures.join("localhost-cert.pem"), &server_pem)?;
        fs::copy(fixtures.join("localhost-key.pem"), &server_key)?;
        fs::copy(fixtures.join("test-ca.pem"), &ca_pem)?;
        fs::set_permissions(&server_pem, fs::Permissions::from_mode(0o444))?;
        fs::set_permissions(&ca_pem, fs::Permissions::from_mode(0o444))?;
        fs::set_permissions(&server_key, fs::Permissions::from_mode(0o600))?;

        let cap_keys = root.join("capability.keys");
        let idem_keys = root.join("idempotency.keys");
        write_mode(&cap_keys, CAPABILITY_KEY_DOCUMENT, 0o600)?;
        write_mode(&idem_keys, IDEMPOTENCY_KEY_DOCUMENT, 0o600)?;

        let backups = root.join("backups");
        fs::create_dir_all(&backups)?;
        fs::set_permissions(&backups, fs::Permissions::from_mode(0o700))?;

        let database_path = root.join("riffdb.redb");
        let projections_path = root.join("projections");
        // Production durability (`Standard` / `CoordinatorDurability::Group`) by default.
        let server_toml = format!(
            "[server]\n\
             database = {:?}\n\
             environment = {:?}\n\
             audience = {:?}\n\
             mcp_listen = \"{LOOPBACK}:{mcp_port}\"\n\
             mcp_origins = [\"http://{LOOPBACK}:3000\"]\n\
             capability_keys = {:?}\n\
             idempotency_keys = {:?}\n\
             \n\
             [server.application_listener]\n\
             mode = \"direct_tls\"\n\
             listen = \"{LOOPBACK}:{port}\"\n\
             public_endpoint = {:?}\n\
             certificate_chain = {:?}\n\
             private_key = {:?}\n\
             \n\
             [server.application_listener.bounds]\n\
             max_connections = 64\n\
             max_streams_per_connection = 128\n\
             handshake_timeout_seconds = 5\n\
             drain_timeout_seconds = 5\n\
             \n\
             [maintenance]\n\
             backup_root = {:?}\n\
             projections_root = {:?}\n",
            database_path,
            ENVIRONMENT,
            AUDIENCE,
            cap_keys,
            idem_keys,
            endpoint,
            server_pem,
            server_key,
            backups,
            projections_path,
        );
        let server_config_path = root.join("riffdbd.toml");
        write_mode(&server_config_path, server_toml.as_bytes(), 0o600)?;

        let operator_credential_path = root.join("operator.credential");
        let operator_config_path = root.join("operator-client.toml");
        Ok(Self {
            _scratch: scratch,
            root,
            bins,
            database_path,
            server_config_path,
            ca_pem,
            endpoint,
            operator_config_path,
            operator_credential_path,
        })
    }

    fn start_daemon(&self) -> TestResult<DaemonProcess> {
        let (daemon, ready_endpoint) =
            DaemonProcess::spawn(&self.bins.riffdbd, &self.server_config_path)?;
        assert_eq!(ready_endpoint, self.endpoint);
        Ok(daemon)
    }

    fn tls_config(&self) -> TestResult<TlsClientConfig> {
        Ok(TlsClientConfig::new(
            CanonicalHttpsEndpoint::parse(&self.endpoint)?,
            ProtectedFilePath::new(self.ca_pem.clone())?,
            TlsServerIdentity::parse(&LOOPBACK.to_string())?,
            Duration::from_secs(5),
            Duration::from_secs(30),
            NonZeroU32::new(4).expect("pool"),
            NonZeroU32::new(64).expect("streams"),
        )?)
    }

    async fn connect_grpc(&self) -> TestResult<RiffDbClient> {
        Ok(RiffDbClient::connect_verified_tls(&self.tls_config()?).await?)
    }

    async fn connect_stable(&self) -> TestResult<StableApplicationClient> {
        Ok(StableApplicationClient::connect_verified_tls(&self.tls_config()?).await?)
    }

    fn metadata_from_file(&self, credential_path: &Path) -> TestResult<CallMetadata> {
        let cred = load_protected_bearer_credential(credential_path)?;
        Ok(CallMetadata::authenticated(cred).with_database(DatabaseAlias::default_alias()))
    }

    fn metadata_from_token(&self, token: &str) -> TestResult<CallMetadata> {
        let cred = BearerCredential::new(token)?;
        Ok(CallMetadata::authenticated(cred).with_database(DatabaseAlias::default_alias()))
    }

    async fn connect_raw_channel(&self) -> TestResult<tonic::transport::Channel> {
        let ca = fs::read(&self.ca_pem)?;
        let tls = tonic::transport::ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(ca))
            .domain_name(LOOPBACK.to_string());
        let channel = tonic::transport::Endpoint::from_shared(self.endpoint.clone())?
            .tls_config(tls)?
            .connect()
            .await?;
        Ok(channel)
    }

    async fn raw_unary(
        &self,
        path: &'static str,
        bearer_token: &str,
        payload: Vec<u8>,
    ) -> TestResult<Result<Vec<u8>, tonic::Status>> {
        let channel = self.connect_raw_channel().await?;
        let mut grpc = tonic::client::Grpc::new(channel);
        grpc.ready().await?;
        let mut request = tonic::Request::new(payload);
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {bearer_token}").parse()?);
        request
            .metadata_mut()
            .insert(riffdb_api_grpc::DATABASE_METADATA_KEY, "default".parse()?);
        let pq = tonic::codegen::http::uri::PathAndQuery::from_static(path);
        Ok(grpc
            .unary(request, pq, RawBytesCodec)
            .await
            .map(tonic::Response::into_inner))
    }

    async fn recover_outcome_rpc(
        &self,
        bearer_token: &str,
        request: &v1::ExecuteCommandRequest,
    ) -> TestResult<Result<v1::GetOutcomeResponse, tonic::Status>> {
        match self
            .raw_unary(
                "/riffdb.v1.CommandService/RecoverOutcome",
                bearer_token,
                request.encode_to_vec(),
            )
            .await?
        {
            Ok(bytes) => Ok(Ok(decode_public_message(&bytes)?)),
            Err(status) => Ok(Err(status)),
        }
    }

    fn run_cli(&self, cwd: &Path, args: &[&str]) -> TestResult<(i32, Value, String)> {
        let out = Command::new(&self.bins.riffdb)
            .current_dir(cwd)
            .args(args)
            .output()?;
        let code = out.status.code().unwrap_or(-1);
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let json = serde_json::from_str(stdout.trim()).unwrap_or_else(|_| {
            serde_json::json!({
                "raw_stdout": stdout.trim(),
                "raw_stderr": stderr.trim(),
            })
        });
        Ok((code, json, stderr))
    }

    fn bootstrap_operator(&self) -> TestResult<CapabilityId> {
        let bootstrap_cfg = self.root.join("bootstrap-client.toml");
        let cfg_text = format!(
            "[client]\n\
             endpoint = {:?}\n\
             database = \"default\"\n\
             output = \"json\"\n\
             max_attempts = 3\n\
             tls_trust_root = {:?}\n\
             tls_server_name = \"{LOOPBACK}\"\n",
            self.endpoint, self.ca_pem
        );
        write_mode(&bootstrap_cfg, cfg_text.as_bytes(), 0o600)?;

        let bootstrap_req = self.root.join("bootstrap.json");
        let req_json = serde_json::json!({
            "principal_id": "lineage-operator",
            "actor_kind": "human",
            "requested_lifetime_seconds": 86400,
            "audiences": [AUDIENCE],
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
                    {"type": "read_commit"},
                    {"type": "scan_commits"},
                    {"type": "read_provenance"}
                ],
                "field_visibility": [],
                "max_scan_rows": 500,
                "approval_required": []
            }
        });
        write_mode(&bootstrap_req, &serde_json::to_vec(&req_json)?, 0o600)?;

        let bootstrap_secret = self.root.join("bootstrap.credential");
        let (code, body, stderr) = self.run_cli(
            &self.root,
            &[
                "--config",
                bootstrap_cfg.to_str().ok_or("path")?,
                "capability",
                "bootstrap",
                "--request",
                bootstrap_req.to_str().ok_or("path")?,
                "--generate",
                bootstrap_secret.to_str().ok_or("path")?,
                "--bearer-output",
                self.operator_credential_path.to_str().ok_or("path")?,
            ],
        )?;
        if code != 0 || body["ok"] != true {
            return Err(test_err(format!(
                "bootstrap failed (code={code}): {body} {stderr}"
            )));
        }
        let cap_id_str = body["result"]["transition"]["identity"]["capability_id"]
            .as_str()
            .ok_or("missing bootstrap capability_id")?;
        let cap_id = CapabilityId::from_bytes(parse_uuid_bytes(cap_id_str)?)?;

        let op_cfg = format!(
            "[client]\n\
             endpoint = {:?}\n\
             database = \"default\"\n\
             output = \"json\"\n\
             max_attempts = 3\n\
             credential_file = {:?}\n\
             tls_trust_root = {:?}\n\
             tls_server_name = \"{LOOPBACK}\"\n",
            self.endpoint, self.operator_credential_path, self.ca_pem
        );
        write_mode(&self.operator_config_path, op_cfg.as_bytes(), 0o600)?;
        Ok(cap_id)
    }
}

fn copy_database_state(harness: &Harness, dst: &Path) -> TestResult<()> {
    if dst.exists() {
        fs::remove_dir_all(dst)?;
    }
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(&harness.root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(text) = name.to_str() else {
            continue;
        };
        if text == "riffdb.redb" || text.starts_with("riffdb.redb.") || text == "projections" {
            copy_tree(&entry.path(), &dst.join(name))?;
        }
    }
    Ok(())
}

fn restore_database_state(harness: &Harness, src: &Path) -> TestResult<()> {
    for entry in fs::read_dir(&harness.root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(text) = name.to_str() else {
            continue;
        };
        if text == "riffdb.redb" || text.starts_with("riffdb.redb.") || text == "projections" {
            if entry.path().is_dir() {
                fs::remove_dir_all(entry.path())?;
            } else {
                fs::remove_file(entry.path())?;
            }
        }
    }
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        copy_tree(&entry.path(), &harness.root.join(entry.file_name()))?;
    }
    Ok(())
}

fn copy_tree(src: &Path, dst: &Path) -> TestResult<()> {
    if src.is_dir() {
        fs::create_dir_all(dst)?;
        for entry in fs::read_dir(src)? {
            let entry = entry?;
            copy_tree(&entry.path(), &dst.join(entry.file_name()))?;
        }
        fs::set_permissions(dst, fs::metadata(src)?.permissions())?;
    } else {
        fs::copy(src, dst)?;
        fs::set_permissions(dst, fs::metadata(src)?.permissions())?;
    }
    Ok(())
}

fn open_stopped_database(database_path: &Path) -> TestResult<RedbOperationalPorts> {
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).ok_or("digest key id")?);
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let inputs = StartupValidationInputs::new(
        Timestamp::new(i64::try_from(now)?, 0)?,
        ReadableCapabilityDigestInventory::new(vec![key])?,
        ReadableIdempotencyDigestInventory::new(vec![key])?,
    );
    let store = RedbStore::open(database_path)?;
    let mut session = store.begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(cursor, EvidencePageLimit::new(64).ok_or("page")?)? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "unexpected findings: {findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical) =
        riffdb_catalog::validate_catalog_history(&mut session)?.into_parts();
    let opened = session.finish(end, historical)?;
    let ports = opened
        .into_parts()
        .3
        .into_operational_after_catalog_validation()?;
    ports.wait_for_exact_locator_fixture_completion()?;
    Ok(ports)
}

fn read_committed_outcome(database_path: &Path, sequence: u64) -> TestResult<StoredOutcomeV1> {
    let ports = open_stopped_database(database_path)?;
    let commit = ports
        .read_commit(CommitSequence::new(sequence).ok_or("seq")?)?
        .ok_or("missing commit")?;
    let provenance = ports
        .read_provenance(commit.provenance_id())?
        .ok_or("missing provenance")?;
    Ok(ports
        .read_stored_outcome(provenance.identity())?
        .ok_or("missing stored outcome")?)
}

fn seed_pending_admission(database_path: &Path, outcome: &StoredOutcomeV1) -> TestResult<()> {
    let ports = open_stopped_database(database_path)?;
    let pending = StoredPendingAdmissionV1::new_with_causation(
        outcome.identity().clone(),
        outcome.canonical_input_hash(),
        outcome.admission_request_id(),
        outcome.plan().clone(),
        outcome.logical_time(),
        outcome.actor().clone(),
        outcome.partition_key().clone(),
        outcome.admitted_claims().clone(),
        outcome.causation(),
    )?
    .with_service_values(outcome.service_values().clone())?
    .with_lineage_id(outcome.lineage_id());
    let ctx = PreEvaluationCommitContext::new(
        pending.clone(),
        hash_partition_key(pending.partition_key().as_bytes()),
        Vec::new(),
    )?;
    let req = AdmissionRequestV1::new(
        IdempotencyLookupCandidatesV1::new(vec![pending.identity().clone()])?,
        &ctx,
    )?;
    assert!(matches!(
        AdmissionRepository::admit_or_resolve(&ports, req)?,
        AdmissionResultV1::Created(_)
    ));
    Ok(())
}

fn read_varint(bytes: &[u8], cursor: &mut usize) -> Option<u64> {
    let mut value = 0_u64;
    let mut shift = 0_u32;
    while *cursor < bytes.len() && shift < 64 {
        let byte = bytes[*cursor];
        *cursor += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
    }
    None
}

/// Extracts `(kind_varint, code_str, idempotency_diagnostic)` from an encoded
/// `riffdb.v1.PublicError` payload (`tonic::Status::details()`).
///
/// Field 1 = `PublicErrorKind` (varint `2` = `IDEMPOTENCY_KEY_REUSE`),
/// Field 2 = `code` (`"idempotency_key_reuse"`),
/// Field 10 = `IdempotencyKeyReuseDetails { string diagnostic = 1; }`.
fn parse_wire_public_error(details: &[u8]) -> (u64, String, Option<String>) {
    let mut cursor = 0_usize;
    let mut kind = 0_u64;
    let mut code = String::new();
    let mut diagnostic = None;
    while let Some(tag) = read_varint(details, &mut cursor) {
        let field_number = tag >> 3;
        let wire_type = tag & 0x07;
        match wire_type {
            0 => {
                let Some(val) = read_varint(details, &mut cursor) else {
                    break;
                };
                if field_number == 1 {
                    kind = val;
                }
            }
            2 => {
                let Some(len) = read_varint(details, &mut cursor) else {
                    break;
                };
                let Ok(len) = usize::try_from(len) else {
                    break;
                };
                if cursor + len > details.len() {
                    break;
                }
                let slice = &details[cursor..cursor + len];
                cursor += len;
                if field_number == 2 {
                    code = String::from_utf8_lossy(slice).into_owned();
                } else if field_number == 10 {
                    let mut inner = 0_usize;
                    while let Some(inner_tag) = read_varint(slice, &mut inner) {
                        if inner_tag == 0x0a {
                            if let Some(dlen) = read_varint(slice, &mut inner)
                                && let Ok(dlen) = usize::try_from(dlen)
                                && inner + dlen <= slice.len()
                            {
                                diagnostic = Some(
                                    String::from_utf8_lossy(&slice[inner..inner + dlen])
                                        .into_owned(),
                                );
                                inner += dlen;
                            }
                        } else {
                            break;
                        }
                    }
                }
            }
            _ => break,
        }
    }
    (kind, code, diagnostic)
}

fn assert_wire_key_held_by_another_capability(status: &tonic::Status, label: &str) {
    assert_eq!(
        status.code(),
        tonic::Code::AlreadyExists,
        "{label}: expected AlreadyExists (IdempotencyKeyReuse), got {status:?}"
    );
    let (kind, code, diag) = parse_wire_public_error(status.details());
    assert_eq!(
        kind, 2,
        "{label}: expected PUBLIC_ERROR_KIND_IDEMPOTENCY_KEY_REUSE (2)"
    );
    assert_eq!(
        code, "idempotency_key_reuse",
        "{label}: unexpected PublicError.code"
    );
    assert_eq!(
        diag.as_deref(),
        Some(KEY_HELD_DIAGNOSTIC),
        "{label}: expected diagnostic {KEY_HELD_DIAGNOSTIC:?}, got {diag:?}"
    );
}

struct LineageSchemaIds {
    lineage: String,
    write_note_id: u32,
    update_note_id: u32,
    note_entity_id: u32,
    note_visible_fields: Vec<u32>,
    note_secret_field_id: u32,
    query_module_hash: Vec<u8>,
    reactive_module_hash: Vec<u8>,
}

async fn deploy_lineage_schema(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
) -> TestResult<LineageSchemaIds> {
    let compiled = riffdb_contract_compiler::compile_contract_source(LINEAGE_CONTRACT)?;
    let lineage = compiled.lineage().as_str().to_owned();
    let bundle_hash = compiled.bundle_hash().as_bytes().to_vec();

    let deploy = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: generate_request_id()?.into_bytes().to_vec(),
                source: LINEAGE_CONTRACT.to_owned(),
                expected_active_version: None,
                expected_active_bundle_hash: Vec::new(),
                expected_candidate_bundle_hash: Vec::new(),
                retire_serving_versions_before: None,
            },
            admin,
        )
        .await?;
    assert!(
        matches!(
            deploy.result,
            Some(v1::deploy_contract_response::Result::Activated(_))
        ),
        "expected contract deployment to activate: {deploy:?}"
    );

    let contract_selector = app_v1::ContractSelector {
        lineage: lineage.clone(),
        version: 1,
        bundle_hash,
    };
    let query_module_hash = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: generate_request_id()?.into_bytes().to_vec(),
                contract: Some(contract_selector.clone()),
                module_name: "lineage_notes".to_owned(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: "NotesByOrg".to_owned(),
                    source: LINEAGE_QUERY.to_owned(),
                }],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AnyActive(true),
                ),
            },
            admin,
        )
        .await?
        .module
        .ok_or("missing deployed query module")?
        .module_hash;

    let reactive_module_hash = client
        .deploy_reactive_module(
            app_v1::DeployReactiveModuleRequest {
                request_id: generate_request_id()?.into_bytes().to_vec(),
                contract: Some(contract_selector),
                source: LINEAGE_REACTIVE.to_owned(),
                query_module_hashes: vec![query_module_hash.clone()],
            },
            admin,
        )
        .await?
        .module
        .ok_or("missing deployed reactive module")?
        .module_hash;

    let write_note = compiled
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "WriteNote")
        .ok_or("missing WriteNote")?;
    let update_note = compiled
        .commands()
        .iter()
        .find(|cmd| cmd.name() == "UpdateNote")
        .ok_or("missing UpdateNote")?;
    let note_entity = compiled
        .schema()
        .entities()
        .iter()
        .find(|ent| ent.name() == "Note")
        .ok_or("missing Note")?;

    let mut note_visible_fields: Vec<u32> = note_entity
        .record()
        .fields()
        .iter()
        .filter(|f| f.name() != "secret_tag")
        .map(|f| f.id().get())
        .collect();
    note_visible_fields.sort_unstable();
    let note_secret_field_id = note_entity
        .record()
        .fields()
        .iter()
        .find(|f| f.name() == "secret_tag")
        .ok_or("missing secret_tag")?
        .id()
        .get();

    Ok(LineageSchemaIds {
        lineage,
        write_note_id: write_note.command_id().get(),
        update_note_id: update_note.command_id().get(),
        note_entity_id: note_entity.id().get(),
        note_visible_fields,
        note_secret_field_id,
        query_module_hash,
        reactive_module_hash,
    })
}

fn full_note_grant(
    schema: &LineageSchemaIds,
    principal_uuid: &str,
) -> TestResult<v1::CapabilityGrant> {
    use v1::capability_permission::Permission;
    let permissions = canonicalize_capability_permissions(
        [
            Permission::ReadContract(v1::Unit {}),
            Permission::ApplicationRoleIdentity(ROLE_HASH_BYTES.to_vec()),
            Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: schema.lineage.clone(),
                stable_id: schema.write_note_id,
            }),
            Permission::InvokeCommand(v1::LineageScopedStableId {
                contract_lineage: schema.lineage.clone(),
                stable_id: schema.update_note_id,
            }),
            Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                contract_lineage: schema.lineage.clone(),
                query_module_hash: schema.query_module_hash.clone(),
                query_name: "NotesByOrg".to_owned(),
            }),
            Permission::ReadEntity(v1::LineageScopedStableId {
                contract_lineage: schema.lineage.clone(),
                stable_id: schema.note_entity_id,
            }),
            Permission::ConsumeEventStream(v1::ReactiveOperationPermission {
                contract_lineage: schema.lineage.clone(),
                reactive_module_hash: schema.reactive_module_hash.clone(),
                operation_name: "NoteStream".to_owned(),
            }),
        ]
        .into_iter()
        .map(|permission| v1::CapabilityPermission {
            permission: Some(permission),
        })
        .collect(),
    )?;

    Ok(v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions,
        field_visibility: vec![v1::EntityFieldVisibility {
            contract_lineage: schema.lineage.clone(),
            entity_type_id: schema.note_entity_id,
            field_ids: schema.note_visible_fields.clone(),
            secret_field_ids: Vec::new(),
        }],
        max_scan_rows: 100,
        approval_required: Vec::new(),
        row_policy: Some(v1::CapabilityRowPolicyGrant {
            application_role_hash: ROLE_HASH_BYTES.to_vec(),
            principal_facts: vec![v1::CapabilityPrincipalFact {
                name: "id".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(
                        parse_uuid_bytes(principal_uuid)?.to_vec(),
                    )),
                }),
            }],
            policies: vec![v1::CapabilityRowPolicyBinding {
                contract_lineage: schema.lineage.clone(),
                entity_type_id: schema.note_entity_id,
                policy_name: "NoteOwnership".to_owned(),
                operations: vec![
                    v1::CapabilityRowPolicyOperation::Read as i32,
                    v1::CapabilityRowPolicyOperation::Create as i32,
                    v1::CapabilityRowPolicyOperation::Update as i32,
                ],
            }],
        }),
        export: None,
        reimport: None,
        vector_inspection: None,
    })
}

fn write_note_proto_input(
    request_key: &str,
    org_seed: u32,
    note_seed: u32,
    owner_uuid: &str,
    body: &str,
) -> v1::Value {
    let mut fields = vec![
        v1::ValueField {
            field_id: None,
            name: "body".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue(body.to_owned())),
            }),
        },
        v1::ValueField {
            field_id: None,
            name: "note_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(uuid_bytes(note_seed).to_vec())),
            }),
        },
        v1::ValueField {
            field_id: None,
            name: "org_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(uuid_bytes(org_seed).to_vec())),
            }),
        },
        v1::ValueField {
            field_id: None,
            name: "owner_id".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::UuidValue(
                    parse_uuid_bytes(owner_uuid).expect("owner").to_vec(),
                )),
            }),
        },
        v1::ValueField {
            field_id: None,
            name: "request_key".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue(request_key.to_owned())),
            }),
        },
        v1::ValueField {
            field_id: None,
            name: "secret_tag".to_owned(),
            value: Some(v1::Value {
                kind: Some(v1::value::Kind::StringValue("s3cr3t".to_owned())),
            }),
        },
    ];
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    v1::Value {
        kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
    }
}

fn build_execute_write_note(
    request_key: &str,
    org_seed: u32,
    note_seed: u32,
    owner_uuid: &str,
    body: &str,
) -> TestResult<v1::ExecuteCommandRequest> {
    Ok(v1::ExecuteCommandRequest {
        request_id: generate_request_id()?.into_bytes().to_vec(),
        command_name: "WriteNote".to_owned(),
        expected_contract_version: Some(1),
        input: Some(write_note_proto_input(
            request_key,
            org_seed,
            note_seed,
            owner_uuid,
            body,
        )),
    })
}

fn build_get_outcome_raw_key(
    schema: &LineageSchemaIds,
    request_key: &str,
) -> TestResult<v1::GetOutcomeRequest> {
    Ok(v1::GetOutcomeRequest {
        request_id: generate_request_id()?.into_bytes().to_vec(),
        contract_lineage: schema.lineage.clone(),
        command_name: "WriteNote".to_owned(),
        idempotency_key: request_key.to_owned(),
        outcome_uri: None,
    })
}

fn build_get_outcome_locator(outcome_uri: &str) -> TestResult<v1::GetOutcomeRequest> {
    Ok(v1::GetOutcomeRequest {
        request_id: generate_request_id()?.into_bytes().to_vec(),
        contract_lineage: String::new(),
        command_name: String::new(),
        idempotency_key: String::new(),
        outcome_uri: Some(outcome_uri.to_owned()),
    })
}

fn cli_grant_json(schema: &LineageSchemaIds, principal_uuid: &str) -> Value {
    let role_hash_hex = hex_encode(&ROLE_HASH_BYTES);
    serde_json::json!({
        "principal_id": principal_uuid,
        "actor_kind": "service",
        "requested_lifetime_seconds": 3600,
        "audiences": [AUDIENCE],
        "grant": {
            "tenant_scope": {"type": "global"},
            "partition_scope": {"type": "all"},
            "permissions": [
                {"type": "read_contract"},
                {
                    "type": "application_role_identity",
                    "application_role_hash": role_hash_hex
                },
                {
                    "type": "invoke_command",
                    "contract_lineage": schema.lineage,
                    "stable_id": schema.write_note_id
                },
                {
                    "type": "invoke_command",
                    "contract_lineage": schema.lineage,
                    "stable_id": schema.update_note_id
                }
            ],
            "field_visibility": [
                {
                    "contract_lineage": schema.lineage,
                    "entity_type_id": schema.note_entity_id,
                    "field_ids": schema.note_visible_fields
                }
            ],
            "max_scan_rows": 100,
            "approval_required": [],
            "row_policy": {
                "application_role_hash": role_hash_hex,
                "principal_facts": [
                    {
                        "name": "id",
                        "value": {"type": "uuid", "value": principal_uuid}
                    }
                ],
                "policies": [
                    {
                        "contract_lineage": schema.lineage,
                        "entity_type_id": schema.note_entity_id,
                        "policy_name": "NoteOwnership",
                        "operations": ["read", "create", "update"]
                    }
                ]
            }
        }
    })
}

/// OBL-0429-1: Through a real riffdbd, a capability rotated with
/// `riffdb capability rotate` recovers, replays and looks up its predecessor's
/// pending and complete outcomes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007, DRV-001, CTX-005
async fn a_rotated_capability_recovers_its_predecessors_outcome() -> TestResult<()> {
    let harness = Harness::new("obl-0429-1")?;
    let mut daemon = harness.start_daemon()?;
    let _bootstrap_id = harness.bootstrap_operator()?;

    let mut admin_client = harness.connect_grpc().await?;
    let admin_meta = harness.metadata_from_file(&harness.operator_credential_path)?;
    let schema = deploy_lineage_schema(&mut admin_client, &admin_meta).await?;

    // Mint predecessor C1 via `riffdb capability create` (recording inventory).
    let c1_req_path = harness.root.join("c1-request.json");
    write_mode(
        &c1_req_path,
        &serde_json::to_vec(&cli_grant_json(&schema, PRINCIPAL_A))?,
        0o600,
    )?;
    let c1_cred_path = harness.root.join("c1.credential");
    let inventory_path = harness.root.join("capabilities.inventory.json");
    let (code, create_json, stderr) = harness.run_cli(
        &harness.root,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "capability",
            "create",
            "--request",
            c1_req_path.to_str().ok_or("path")?,
            "--credential-output",
            c1_cred_path.to_str().ok_or("path")?,
            "--inventory-file",
            inventory_path.to_str().ok_or("path")?,
        ],
    )?;
    assert_eq!(
        code, 0,
        "capability create C1 failed: {create_json} {stderr}"
    );
    let c1_id = create_json["result"]["transition"]["identity"]["capability_id"]
        .as_str()
        .ok_or("missing c1 capability_id")?
        .to_owned();

    // Also mint a reissued (non-rotated) sibling capability via `capability create`
    // to confirm that `capability create` does NOT inherit C1's lineage.
    let reissued_cred_path = harness.root.join("reissued.credential");
    let (code, reissued_json, stderr) = harness.run_cli(
        &harness.root,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "capability",
            "create",
            "--request",
            c1_req_path.to_str().ok_or("path")?,
            "--credential-output",
            reissued_cred_path.to_str().ok_or("path")?,
            "--inventory-file",
            inventory_path.to_str().ok_or("path")?,
        ],
    )?;
    assert_eq!(
        code, 0,
        "capability create reissued failed: {reissued_json} {stderr}"
    );
    let reissued_token = fs::read_to_string(&reissued_cred_path)?.trim().to_owned();

    // Commit C1's complete command `key-complete-1`.
    let c1_meta = harness.metadata_from_file(&c1_cred_path)?;
    let complete_1 = admin_client
        .execute(
            build_execute_write_note("key-complete-1", 1, 10, PRINCIPAL_A, "complete-from-c1")?,
            &c1_meta,
        )
        .await?;
    assert!(!is_replayed_response(&complete_1));
    let complete_1_seq = complete_1.commit_sequence;
    let complete_1_uri = complete_1
        .outcome_uri
        .clone()
        .ok_or("missing outcome_uri on complete_1")?;

    // Save store state before `key-pending-1`, execute `key-pending-1` as C1 to
    // capture its exact frozen admission facts, restore pre-pending store state,
    // and seed `StoredPendingAdmissionV1` for `key-pending-1`.
    drop(admin_client);
    daemon.shutdown()?;
    let saved_before_pending = harness.root.join("saved-before-pending");
    copy_database_state(&harness, &saved_before_pending)?;

    let mut daemon = harness.start_daemon()?;
    let mut temp_client = harness.connect_grpc().await?;
    let temp_exec = temp_client
        .execute(
            build_execute_write_note("key-pending-1", 1, 11, PRINCIPAL_A, "pending-from-c1")?,
            &c1_meta,
        )
        .await?;
    let temp_seq = temp_exec.commit_sequence;
    drop(temp_client);
    daemon.shutdown()?;

    let pending_template = read_committed_outcome(&harness.database_path, temp_seq)?;
    restore_database_state(&harness, &saved_before_pending)?;
    seed_pending_admission(&harness.database_path, &pending_template)?;

    // Start riffdbd again under production durability and rotate C1 -> C2 (online).
    let mut daemon = harness.start_daemon()?;
    let c2_cred_path = harness.root.join("c2-rotated.credential");
    let (code, rotate_json, stderr) = harness.run_cli(
        &harness.root,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "capability",
            "rotate",
            &c1_id,
            "--request",
            c1_req_path.to_str().ok_or("path")?,
            "--credential-output",
            c2_cred_path.to_str().ok_or("path")?,
            "--inventory-file",
            inventory_path.to_str().ok_or("path")?,
            "--revoke-old",
        ],
    )?;
    assert_eq!(
        code, 0,
        "online capability rotate C1 -> C2 failed: {rotate_json} {stderr}"
    );
    let c2_id = rotate_json["result"]["new_capability_id"]
        .as_str()
        .ok_or("missing c2 new_capability_id")?
        .to_owned();
    let c2_token = fs::read_to_string(&c2_cred_path)?.trim().to_owned();
    let c2_meta = harness.metadata_from_file(&c2_cred_path)?;
    let mut client = harness.connect_grpc().await?;

    // 1. Reissued (non-rotated) capability MUST NOT recover C1's complete or pending outcomes.
    let reissued_get = harness
        .raw_unary(
            "/riffdb.v1.CommandService/GetOutcome",
            &reissued_token,
            build_get_outcome_raw_key(&schema, "key-complete-1")?.encode_to_vec(),
        )
        .await?
        .expect_err("reissued non-rotated capability must not read C1's outcome");
    assert_wire_key_held_by_another_capability(&reissued_get, "reissued GetOutcome complete");

    // 2. Rotated C2 looks up C1's pending reservation via GetOutcome and RecoverOutcome
    //    (both release the pending state as `OutcomeUnknown`), and then replays/resumes it!
    let pending_get = client
        .get_outcome(
            build_get_outcome_raw_key(&schema, "key-pending-1")?,
            &c2_meta,
        )
        .await
        .expect_err("pending outcome lookup should report OutcomeUnknown");
    assert!(
        matches!(pending_get, ClientError::OutcomeUnknown(_))
            || matches!(
                &pending_get,
                ClientError::Public(err) if err.kind() == PublicErrorKind::OutcomeUnknown
            ),
        "expected OutcomeUnknown on rotated GetOutcome of pending key, got {pending_get:?}"
    );
    let pending_recover = harness
        .recover_outcome_rpc(
            &c2_token,
            &build_execute_write_note("key-pending-1", 1, 11, PRINCIPAL_A, "pending-from-c1")?,
        )
        .await?
        .expect_err("pending outcome recovery should report OutcomeUnknown");
    assert_eq!(
        pending_recover.code(),
        tonic::Code::Unknown,
        "expected tonic::Code::Unknown (OutcomeUnknown) on rotated RecoverOutcome of pending key, got {pending_recover:?}"
    );

    // 3. Rotated C2 looks up, recovers, and replays C1's complete outcome.
    let got_raw = client
        .get_outcome(
            build_get_outcome_raw_key(&schema, "key-complete-1")?,
            &c2_meta,
        )
        .await?;
    assert!(
        matches!(
            got_raw.result,
            Some(v1::get_outcome_response::Result::Found(ref found))
                if found.commit_sequence == complete_1_seq
        ),
        "rotated GetOutcome(raw_key) did not return C1's outcome: {got_raw:?}"
    );
    let got_uri = client
        .get_outcome(build_get_outcome_locator(&complete_1_uri)?, &c2_meta)
        .await?;
    assert!(
        matches!(
            got_uri.result,
            Some(v1::get_outcome_response::Result::Found(ref found))
                if found.commit_sequence == complete_1_seq
        ),
        "rotated GetOutcome(outcome_uri) did not return C1's outcome: {got_uri:?}"
    );
    let recovered_complete = harness
        .recover_outcome_rpc(
            &c2_token,
            &build_execute_write_note("key-complete-1", 1, 10, PRINCIPAL_A, "complete-from-c1")?,
        )
        .await?
        .map_err(|st| test_err(format!("rotated RecoverOutcome failed: {st:?}")))?;
    assert!(
        matches!(
            recovered_complete.result,
            Some(v1::get_outcome_response::Result::Found(ref found))
                if found.commit_sequence == complete_1_seq
        ),
        "rotated RecoverOutcome did not return C1's outcome: {recovered_complete:?}"
    );
    let replayed_complete = client
        .execute(
            build_execute_write_note("key-complete-1", 1, 10, PRINCIPAL_A, "complete-from-c1")?,
            &c2_meta,
        )
        .await?;
    assert!(is_replayed_response(&replayed_complete));
    assert_eq!(replayed_complete.commit_sequence, complete_1_seq);

    // 4. Rotated C2 retries C1's pending key, resuming and completing it once!
    let resumed_pending = client
        .execute(
            build_execute_write_note("key-pending-1", 1, 11, PRINCIPAL_A, "pending-from-c1")?,
            &c2_meta,
        )
        .await?;
    assert_eq!(resumed_pending.commit_sequence, complete_1_seq + 1);
    let looked_up_after_resume = client
        .get_outcome(
            build_get_outcome_raw_key(&schema, "key-pending-1")?,
            &c2_meta,
        )
        .await?;
    assert!(matches!(
        looked_up_after_resume.result,
        Some(v1::get_outcome_response::Result::Found(ref found))
            if found.commit_sequence == complete_1_seq + 1
    ));

    // 5. C2 commits its own command `key-complete-2`, then we rotate C2 -> C3
    //    using the offline `--database-path` rotate path (quiescent copy, no inventory)
    //    and verify transitive lineage C1 -> C2 -> C3!
    let complete_2 = client
        .execute(
            build_execute_write_note("key-complete-2", 1, 12, PRINCIPAL_A, "complete-from-c2")?,
            &c2_meta,
        )
        .await?;
    assert!(!is_replayed_response(&complete_2));
    let complete_2_seq = complete_2.commit_sequence;

    drop(client);
    daemon.shutdown()?;
    let quiescent_copy = harness.root.join("quiescent-inspect");
    copy_database_state(&harness, &quiescent_copy)?;
    let quiescent_db = quiescent_copy.join("riffdb.redb");

    let mut daemon = harness.start_daemon()?;
    let c3_cred_path = harness.root.join("c3-offline-rotated.credential");
    let (code, offline_json, stderr) = harness.run_cli(
        &harness.root,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "capability",
            "rotate",
            &c2_id,
            "--database-path",
            quiescent_db.to_str().ok_or("path")?,
            "--credential-output",
            c3_cred_path.to_str().ok_or("path")?,
            "--revoke-old",
        ],
    )?;
    assert_eq!(
        code, 0,
        "offline --database-path capability rotate C2 -> C3 failed: {offline_json} {stderr}"
    );
    let c3_meta = harness.metadata_from_file(&c3_cred_path)?;
    let mut client = harness.connect_grpc().await?;

    // C3 recovers both C2's `key-complete-2` and C1's `key-complete-1`.
    let c3_replayed_c2 = client
        .execute(
            build_execute_write_note("key-complete-2", 1, 12, PRINCIPAL_A, "complete-from-c2")?,
            &c3_meta,
        )
        .await?;
    assert!(is_replayed_response(&c3_replayed_c2));
    assert_eq!(c3_replayed_c2.commit_sequence, complete_2_seq);

    let c3_replayed_c1 = client
        .execute(
            build_execute_write_note("key-complete-1", 1, 10, PRINCIPAL_A, "complete-from-c1")?,
            &c3_meta,
        )
        .await?;
    assert!(is_replayed_response(&c3_replayed_c1));
    assert_eq!(c3_replayed_c1.commit_sequence, complete_1_seq);

    drop(client);
    daemon.shutdown()?;
    Ok(())
}

/// OBL-0429-2: Through a real riffdbd, a sibling capability of the same
/// principal presenting a held key, with equal and different input, pending and
/// complete, by retry, `GetOutcome` and `RecoverOutcome`, gets
/// `IdempotencyKeyReuse` with `KeyHeldByAnotherCapability`, nothing committed
/// and nothing released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007, DRV-001, CTX-005
async fn a_sibling_capability_gets_key_reuse_for_a_held_key() -> TestResult<()> {
    let harness = Harness::new("obl-0429-2")?;
    let mut daemon = harness.start_daemon()?;
    let _bootstrap_id = harness.bootstrap_operator()?;

    let mut admin = harness.connect_grpc().await?;
    let admin_meta = harness.metadata_from_file(&harness.operator_credential_path)?;
    let schema = deploy_lineage_schema(&mut admin, &admin_meta).await?;

    let issue = async |client: &mut RiffDbClient, principal: &str| -> TestResult<String> {
        let resp = client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: generate_request_id()?.into_bytes().to_vec(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: generate_capability_id()?.into_bytes().to_vec(),
                    principal_id: principal.to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(full_note_grant(&schema, principal)?),
                    rotates_capability_id: None,
                },
                &admin_meta,
            )
            .await?;
        let Some(v1::create_capability_response::Result::Normal(normal)) = resp.result else {
            return Err(test_err("expected normal capability creation"));
        };
        let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result
        else {
            return Err(test_err("expected created capability"));
        };
        Ok(created.token)
    };

    let c1_token = issue(&mut admin, PRINCIPAL_A).await?;
    let sibling_token = issue(&mut admin, PRINCIPAL_A).await?;
    let other_principal_token = issue(&mut admin, PRINCIPAL_B).await?;
    let c1_meta = harness.metadata_from_token(&c1_token)?;
    let other_meta = harness.metadata_from_token(&other_principal_token)?;

    // C1 commits complete command `held-complete`.
    let completed = admin
        .execute(
            build_execute_write_note("held-complete", 2, 20, PRINCIPAL_A, "secret-body-from-c1")?,
            &c1_meta,
        )
        .await?;
    let completed_seq = completed.commit_sequence;
    let completed_uri = completed.outcome_uri.clone().ok_or("missing outcome_uri")?;

    // Seed pending command `held-pending` owned by C1.
    drop(admin);
    daemon.shutdown()?;
    let saved = harness.root.join("saved-before-held-pending");
    copy_database_state(&harness, &saved)?;

    let mut daemon = harness.start_daemon()?;
    let mut temp = harness.connect_grpc().await?;
    let pending_commit = temp
        .execute(
            build_execute_write_note("held-pending", 2, 21, PRINCIPAL_A, "pending-body-from-c1")?,
            &c1_meta,
        )
        .await?;
    let pending_seq = pending_commit.commit_sequence;
    drop(temp);
    daemon.shutdown()?;

    let pending_outcome = read_committed_outcome(&harness.database_path, pending_seq)?;
    restore_database_state(&harness, &saved)?;
    seed_pending_admission(&harness.database_path, &pending_outcome)?;

    let mut daemon = harness.start_daemon()?;

    // Exercise all 11 sibling combinations across pending & complete, equal & different
    // input, and retry / GetOutcome (raw + locator) / RecoverOutcome!
    let sibling_cases: Vec<(&str, &'static str, Vec<u8>)> = vec![
        (
            "pending + equal input + Execute retry",
            "/riffdb.v1.CommandService/Execute",
            build_execute_write_note("held-pending", 2, 21, PRINCIPAL_A, "pending-body-from-c1")?
                .encode_to_vec(),
        ),
        (
            "pending + different input + Execute retry",
            "/riffdb.v1.CommandService/Execute",
            build_execute_write_note("held-pending", 2, 99, PRINCIPAL_A, "different-sibling-body")?
                .encode_to_vec(),
        ),
        (
            "pending + GetOutcome(raw_key)",
            "/riffdb.v1.CommandService/GetOutcome",
            build_get_outcome_raw_key(&schema, "held-pending")?.encode_to_vec(),
        ),
        (
            "pending + equal input + RecoverOutcome",
            "/riffdb.v1.CommandService/RecoverOutcome",
            build_execute_write_note("held-pending", 2, 21, PRINCIPAL_A, "pending-body-from-c1")?
                .encode_to_vec(),
        ),
        (
            "pending + different input + RecoverOutcome",
            "/riffdb.v1.CommandService/RecoverOutcome",
            build_execute_write_note("held-pending", 2, 99, PRINCIPAL_A, "different-sibling-body")?
                .encode_to_vec(),
        ),
        (
            "complete + equal input + Execute retry",
            "/riffdb.v1.CommandService/Execute",
            build_execute_write_note("held-complete", 2, 20, PRINCIPAL_A, "secret-body-from-c1")?
                .encode_to_vec(),
        ),
        (
            "complete + different input + Execute retry",
            "/riffdb.v1.CommandService/Execute",
            build_execute_write_note(
                "held-complete",
                2,
                98,
                PRINCIPAL_A,
                "different-sibling-body",
            )?
            .encode_to_vec(),
        ),
        (
            "complete + GetOutcome(raw_key)",
            "/riffdb.v1.CommandService/GetOutcome",
            build_get_outcome_raw_key(&schema, "held-complete")?.encode_to_vec(),
        ),
        (
            "complete + GetOutcome(outcome_uri)",
            "/riffdb.v1.CommandService/GetOutcome",
            build_get_outcome_locator(&completed_uri)?.encode_to_vec(),
        ),
        (
            "complete + equal input + RecoverOutcome",
            "/riffdb.v1.CommandService/RecoverOutcome",
            build_execute_write_note("held-complete", 2, 20, PRINCIPAL_A, "secret-body-from-c1")?
                .encode_to_vec(),
        ),
        (
            "complete + different input + RecoverOutcome",
            "/riffdb.v1.CommandService/RecoverOutcome",
            build_execute_write_note(
                "held-complete",
                2,
                98,
                PRINCIPAL_A,
                "different-sibling-body",
            )?
            .encode_to_vec(),
        ),
    ];

    for (label, rpc_path, payload) in sibling_cases {
        let status = harness
            .raw_unary(rpc_path, &sibling_token, payload)
            .await?
            .expect_err(&format!("{label}: sibling must be refused"));
        assert_wire_key_held_by_another_capability(&status, label);
        let status_text = format!("{status:?}");
        assert!(
            !status_text.contains("secret-body-from-c1")
                && !status_text.contains("pending-body-from-c1"),
            "{label}: sibling refusal leaked stored payload: {status_text}"
        );
    }

    // Verify nothing was committed by any of the sibling probes: commit scan still ends
    // at `completed_seq`, and `held-pending` is still pending and completable by C1!
    let mut verifier = harness.connect_grpc().await?;
    let page = verifier
        .scan_commits(
            v1::ScanCommitsRequest {
                request_id: generate_request_id()?.into_bytes().to_vec(),
                page: Some(v1::PageRequest {
                    limit: Some(64),
                    cursor: None,
                }),
                observed_history_incarnation: None,
            },
            &admin_meta,
        )
        .await?
        .page
        .ok_or("missing commit page")?;
    assert_eq!(
        page.items.last().map(|c| c.commit_sequence),
        Some(completed_seq),
        "sibling probes must commit nothing"
    );

    // Other principal presenting `held-complete` executes fresh under its own policy.
    let other_lookup = verifier
        .get_outcome(
            build_get_outcome_raw_key(&schema, "held-complete")?,
            &other_meta,
        )
        .await?;
    assert!(
        matches!(
            other_lookup.result,
            Some(v1::get_outcome_response::Result::NotFound(_))
        ),
        "another principal must see NotFound on outcome lookup: {other_lookup:?}"
    );
    let other_fresh = verifier
        .execute(
            build_execute_write_note("held-complete", 2, 30, PRINCIPAL_B, "other-principal-fresh")?,
            &other_meta,
        )
        .await?;
    assert!(!is_replayed_response(&other_fresh));
    assert_eq!(other_fresh.commit_sequence, completed_seq + 1);

    // C1 itself still completes `held-pending` cleanly.
    let c1_completed_pending = verifier
        .execute(
            build_execute_write_note("held-pending", 2, 21, PRINCIPAL_A, "pending-body-from-c1")?,
            &c1_meta,
        )
        .await?;
    assert_eq!(c1_completed_pending.commit_sequence, completed_seq + 2);

    drop(verifier);
    daemon.shutdown()?;
    Ok(())
}

/// OBL-0429-3: Through a real riffdbd and each SDK, a sibling capability that
/// re-pulls a reacted item and reacts gets `IdempotencyKeyReuse`, the SDK
/// acknowledges the item, and the reaction committed once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007, DRV-001, CTX-005
async fn a_sibling_reaction_under_a_held_key_is_complete_and_acknowledged() -> TestResult<()> {
    let harness = Harness::new("obl-0429-3")?;
    let mut daemon = harness.start_daemon()?;
    let _bootstrap_id = harness.bootstrap_operator()?;

    // Copy TicketDesk application into our scratch workspace and deploy it.
    let app_dir = harness.root.join("ticketdesk");
    copy_tree(&workspace_root().join("examples/ticketdesk"), &app_dir)?;
    let (code, deploy_json, stderr) = harness.run_cli(
        &app_dir,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "application",
            "deploy",
            "riffdb.application.json",
            "--lock",
            "riffdb.application.lock.json",
        ],
    )?;
    assert_eq!(code, 0, "TicketDesk deploy failed: {deploy_json} {stderr}");

    let seeder_cred_path = harness.root.join("seeder.credential");
    let (code, seed_bind, stderr) = harness.run_cli(
        &app_dir,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "role",
            "bind",
            "riffdb.application.json",
            "--role",
            "TicketDeskSeeder",
            "--principal",
            "service:seeder",
            "--actor-kind",
            "service",
            "--lifetime-seconds",
            "3600",
            "--audience",
            AUDIENCE,
            "--credential-output",
            seeder_cred_path.to_str().ok_or("path")?,
        ],
    )?;
    assert_eq!(code, 0, "bind seeder failed: {seed_bind} {stderr}");

    let app_cred_path = harness.root.join("application.credential");
    let (code, app_bind, stderr) = harness.run_cli(
        &app_dir,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "role",
            "bind",
            "riffdb.application.json",
            "--role",
            "TicketDeskApplication",
            "--principal",
            "service:app",
            "--actor-kind",
            "service",
            "--lifetime-seconds",
            "3600",
            "--audience",
            AUDIENCE,
            "--credential-output",
            app_cred_path.to_str().ok_or("path")?,
        ],
    )?;
    assert_eq!(code, 0, "bind application failed: {app_bind} {stderr}");

    // Bind C1 and sibling C2 to role `TicketDeskAgent` for the SAME principal `agent:triage`.
    let c1_cred = harness.root.join("agent-c1.credential");
    let c1_cap_id = "01900000-0000-7000-8000-000000000701";
    let (code, c1_bind, stderr) = harness.run_cli(
        &app_dir,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "role",
            "bind",
            "riffdb.application.json",
            "--role",
            "TicketDeskAgent",
            "--principal",
            "agent:triage",
            "--actor-kind",
            "agent",
            "--lifetime-seconds",
            "3600",
            "--audience",
            AUDIENCE,
            "--capability-id",
            c1_cap_id,
            "--credential-output",
            c1_cred.to_str().ok_or("path")?,
        ],
    )?;
    assert_eq!(code, 0, "bind C1 failed: {c1_bind} {stderr}");

    let c2_cred = harness.root.join("agent-c2-sibling.credential");
    let (code, c2_bind, stderr) = harness.run_cli(
        &app_dir,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "role",
            "bind",
            "riffdb.application.json",
            "--role",
            "TicketDeskAgent",
            "--principal",
            "agent:triage",
            "--actor-kind",
            "agent",
            "--lifetime-seconds",
            "3600",
            "--audience",
            AUDIENCE,
            "--capability-id",
            "01900000-0000-7000-8000-000000000702",
            "--credential-output",
            c2_cred.to_str().ok_or("path")?,
        ],
    )?;
    assert_eq!(code, 0, "bind sibling C2 failed: {c2_bind} {stderr}");

    let mut seeder_client = TicketDeskClient::new(
        harness.connect_stable().await?,
        harness.metadata_from_file(&seeder_cred_path)?,
        AttemptBudget::new(1).expect("budget"),
    );
    let mut app_client = TicketDeskClient::new(
        harness.connect_stable().await?,
        harness.metadata_from_file(&app_cred_path)?,
        AttemptBudget::new(1).expect("budget"),
    );
    let mut agent_c1 = TicketDeskClient::new(
        harness.connect_stable().await?,
        harness.metadata_from_file(&c1_cred)?,
        AttemptBudget::new(1).expect("budget"),
    );
    let mut agent_c2_rust = TicketDeskClient::new(
        harness.connect_stable().await?,
        harness.metadata_from_file(&c2_cred)?,
        AttemptBudget::new(1).expect("budget"),
    );

    // Start `riffdb-driverd` hosting sibling C2 for TypeScript and Go SDKs!
    let sock_dir = tempfile::Builder::new()
        .prefix("rdb-1029-")
        .tempdir_in("/tmp")?;
    fs::set_permissions(sock_dir.path(), fs::Permissions::from_mode(0o700))?;
    let driver_sock = sock_dir.path().join("c2.sock");
    let driver_toml = harness.root.join("c2-driverd.toml");
    let driver_cfg = format!(
        "[driver]\n\
         socket = {:?}\n\
         \n\
         [application]\n\
         lock_file = {:?}\n\
         manifest_file = {:?}\n\
         operation_catalog_file = {:?}\n\
         database = \"default\"\n\
         role = \"TicketDeskAgent\"\n\
         \n\
         [remote]\n\
         endpoint = {:?}\n\
         tls_trust_root = {:?}\n\
         tls_server_name = \"{LOOPBACK}\"\n\
         credential_file = {:?}\n\
         pool_connections = 2\n\
         streams_per_connection = 16\n",
        driver_sock,
        app_dir.join("riffdb.application.lock.json"),
        app_dir.join("generated/riffdb.application.exact.json"),
        app_dir.join("generated/mcp/tools.json"),
        harness.endpoint,
        harness.ca_pem,
        c2_cred,
    );
    write_mode(&driver_toml, driver_cfg.as_bytes(), 0o600)?;
    let mut driver = DriverDaemon::spawn(&harness.bins.driverd, &driver_toml, &driver_sock)?;

    // Build DriverApplicationIdentity JSON matching `c2-driverd.toml`.
    let lock_json: Value =
        serde_json::from_slice(&fs::read(app_dir.join("riffdb.application.lock.json"))?)?;
    let manifest_hash = lock_json["exact_manifest_hash"]
        .as_str()
        .ok_or("manifest_hash")?;
    let catalog_hash = lock_json["artifacts"]
        .as_array()
        .and_then(|arr| arr.iter().find(|a| a["kind"] == "mcp"))
        .and_then(|a| a["content_hash"].as_str())
        .ok_or("catalog_hash")?;
    let bundle_hash = lock_json["contract"]["bundle_hash"]
        .as_str()
        .ok_or("bundle_hash")?;
    let role_hash = lock_json["roles"]
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .find(|r| r["definition"]["name"] == "TicketDeskAgent")
        })
        .and_then(|r| r["definition_hash"].as_str())
        .ok_or("role_hash")?;
    let remote_id_hash = hex_encode(&Sha256::digest(
        format!("{}|{LOOPBACK}", harness.endpoint).as_bytes(),
    ));
    let identity_path = harness.root.join("c2-identity.json");
    let identity_json = serde_json::json!({
        "applicationManifestHash": manifest_hash,
        "operationCatalogHash": catalog_hash,
        "contractLineage": "TicketDesk",
        "contractVersion": 1,
        "contractBundleHash": bundle_hash,
        "database": "default",
        "role": "TicketDeskAgent",
        "roleDefinitionHash": role_hash,
        "remoteIdentityHash": remote_id_hash,
    });
    write_mode(&identity_path, &serde_json::to_vec(&identity_json)?, 0o600)?;

    // Helper: create a ticket in its own org partition for `consumer_name`, have C1
    // pull, commit the reaction once, and nack with delay 0 so sibling C2 re-pulls it!
    let prepare_reacted_redelivery = async |seeder: &mut TicketDeskClient,
                                            app: &mut TicketDeskClient,
                                            c1: &mut TicketDeskClient,
                                            seed_num: u32,
                                            consumer_name: &str|
           -> TestResult<(String, u64)> {
        let cell_org = uuid_string(1000 + seed_num);
        let cell_user = uuid_string(2000 + seed_num);
        let cell_proj = uuid_string(3000 + seed_num);
        let cell_ticket = uuid_string(4000 + seed_num);
        let cell_comment = uuid_string(5000 + seed_num);

        seeder
            .create_organization(CreateOrganizationInput {
                idempotency_key: format!("org-{seed_num}"),
                organization_id: cell_org.clone(),
                name: format!("Org {seed_num}"),
            })
            .await?;
        seeder
            .create_user(CreateUserInput {
                idempotency_key: format!("user-{seed_num}"),
                organization_id: cell_org.clone(),
                user_id: cell_user.clone(),
                email: format!("u{seed_num}@example.com"),
                display_name: "Agent".to_owned(),
            })
            .await?;
        seeder
            .create_project(CreateProjectInput {
                idempotency_key: format!("proj-{seed_num}"),
                organization_id: cell_org.clone(),
                project_id: cell_proj.clone(),
                name: "Project".to_owned(),
            })
            .await?;
        app.create_ticket(CreateTicketInput {
            idempotency_key: format!("ticket-{seed_num}"),
            organization_id: cell_org.clone(),
            ticket_id: cell_ticket.clone(),
            project_id: cell_proj,
            reporter_id: cell_user.clone(),
            assignee_id: cell_user.clone(),
            title: format!("Ticket {seed_num}"),
            status: riffdb_ticketdesk::TicketStatus::Open,
        })
        .await?;

        let consumer = TriageTicketConsumer {
            parameters: TriageTicketParams {
                organization_id: cell_org.clone(),
            },
            consumer_name: consumer_name.to_owned(),
        };
        let pulled = c1.next_triage_ticket(consumer.clone(), 0).await?;
        let [item] = pulled.items.as_slice() else {
            return Err(test_err(format!(
                "expected 1 item for C1, got {}",
                pulled.items.len()
            )));
        };
        let reacted = c1
            .react_comment(
                &consumer,
                item,
                &CreateCommentInput {
                    idempotency_key: format!("c1-react-{seed_num}"),
                    organization_id: cell_org.clone(),
                    comment_id: cell_comment,
                    ticket_id: cell_ticket,
                    author_id: cell_user,
                    body: format!("c1-triage-{seed_num}"),
                },
            )
            .await?;
        assert!(!reacted.replayed);
        let commit_seq = reacted.commit_sequence.ok_or("missing commit_sequence")?;
        c1.nack_triage_ticket(&consumer, item, 0).await?;
        Ok((cell_org, commit_seq))
    };

    // --- SDK 1: Rust ---
    let (rust_org, rust_commit_seq) = prepare_reacted_redelivery(
        &mut seeder_client,
        &mut app_client,
        &mut agent_c1,
        1,
        "triage-rust",
    )
    .await?;
    let rust_consumer = TriageTicketConsumer {
        parameters: TriageTicketParams {
            organization_id: rust_org.clone(),
        },
        consumer_name: "triage-rust".to_owned(),
    };
    let rust_repulled = agent_c2_rust
        .next_triage_ticket(rust_consumer.clone(), 0)
        .await?;
    let [rust_item] = rust_repulled.items.as_slice() else {
        return Err(test_err("expected sibling C2 Rust to re-pull 1 item"));
    };
    let rust_err = agent_c2_rust
        .react_comment(
            &rust_consumer,
            rust_item,
            &CreateCommentInput {
                idempotency_key: "c1-react-1".to_owned(),
                organization_id: rust_org.clone(),
                comment_id: uuid_string(5001),
                ticket_id: uuid_string(4001),
                author_id: uuid_string(2001),
                body: "c1-triage-1".to_owned(),
            },
        )
        .await
        .expect_err("Rust sibling reaction must fail with IdempotencyKeyReuse even on equal input");
    let rust_err_debug = format!("{rust_err:?}");
    assert!(
        rust_err_debug.contains("IdempotencyKeyReuse")
            && rust_err_debug.contains("KeyHeldByAnotherCapability"),
        "Rust sibling reaction expected IdempotencyKeyReuse + KeyHeldByAnotherCapability, got: {rust_err_debug}"
    );
    let rust_after = agent_c2_rust
        .next_triage_ticket(rust_consumer.clone(), 0)
        .await?;
    assert!(
        rust_after.items.is_empty(),
        "Rust SDK must acknowledge the sibling reaction's item"
    );
    if let Some(ApplicationEventConsumerPublicStatus::Exact(status)) =
        agent_c2_rust.triage_ticket_status(&rust_consumer).await?
    {
        assert_eq!(
            status.live_leases, 0,
            "Rust live_leases must be 0 after SDK ack"
        );
    }

    // --- SDK 2: TypeScript ---
    let (ts_org, ts_commit_seq) = prepare_reacted_redelivery(
        &mut seeder_client,
        &mut app_client,
        &mut agent_c1,
        2,
        "triage-ts",
    )
    .await?;
    let ts_report = run_typescript_sibling_reaction(
        &harness.root,
        &driver_sock,
        &identity_path,
        &ts_org,
        &uuid_string(2002),
        &uuid_string(4002),
        &uuid_string(5002),
    )
    .await?;
    assert_eq!(
        ts_report["code"], "RDB-COMMAND-0101",
        "TypeScript sibling reaction report: {ts_report}"
    );
    assert_eq!(
        ts_report["diagnostic"], KEY_HELD_DIAGNOSTIC,
        "TypeScript sibling reaction diagnostic: {ts_report}"
    );
    assert_eq!(
        ts_report["remaining_items"], 0,
        "TypeScript SDK must acknowledge the item: {ts_report}"
    );
    assert_eq!(
        ts_report["live_leases"], 0,
        "TypeScript live_leases must be 0: {ts_report}"
    );

    // --- SDK 3: Python ---
    let (py_org, py_commit_seq) = prepare_reacted_redelivery(
        &mut seeder_client,
        &mut app_client,
        &mut agent_c1,
        3,
        "triage-py",
    )
    .await?;
    let py_report = run_python_sibling_reaction(
        &harness,
        &c2_cred,
        &py_org,
        &uuid_string(2003),
        &uuid_string(4003),
        &uuid_string(5003),
    )
    .await?;
    assert_eq!(
        py_report["code"], "RDB-COMMAND-0101",
        "Python sibling reaction report: {py_report}"
    );
    assert_eq!(
        py_report["diagnostic"], KEY_HELD_DIAGNOSTIC,
        "Python sibling reaction diagnostic: {py_report}"
    );
    assert_eq!(
        py_report["remaining_none"], true,
        "Python SDK must acknowledge the item: {py_report}"
    );
    assert_eq!(
        py_report["live_leases"], 0,
        "Python live_leases must be 0: {py_report}"
    );

    // --- SDK 4: Go ---
    let (go_org, go_commit_seq) = prepare_reacted_redelivery(
        &mut seeder_client,
        &mut app_client,
        &mut agent_c1,
        4,
        "triage-go",
    )
    .await?;
    let go_report = run_go_sibling_reaction(
        &harness.root,
        &driver_sock,
        &identity_path,
        &go_org,
        &uuid_string(2004),
        &uuid_string(4004),
        &uuid_string(5004),
    )
    .await?;
    assert_eq!(
        go_report["code"], "RDB-COMMAND-0101",
        "Go sibling reaction report: {go_report}"
    );
    assert_eq!(
        go_report["diagnostic"], KEY_HELD_DIAGNOSTIC,
        "Go sibling reaction diagnostic: {go_report}"
    );
    assert_eq!(
        go_report["remaining_items"], 0,
        "Go SDK must acknowledge the item: {go_report}"
    );
    assert_eq!(
        go_report["live_leases"], 0,
        "Go live_leases must be 0: {go_report}"
    );

    // Verify each of the 4 tickets has strictly 1 comment (from C1) — reaction committed once!
    for (seed_num, org_id, expected_seq) in [
        (1_u32, &rust_org, rust_commit_seq),
        (2, &ts_org, ts_commit_seq),
        (3, &py_org, py_commit_seq),
        (4, &go_org, go_commit_seq),
    ] {
        let page = app_client
            .ticket_page_after_commit(
                TicketPageParams {
                    organization_id: org_id.clone(),
                    ticket_id: uuid_string(4000 + seed_num),
                },
                expected_seq,
            )
            .await?
            .value;
        let TicketPageResult::Found(found) = page else {
            return Err(test_err("expected TicketPageResult::Found"));
        };
        assert_eq!(
            found.comments.len(),
            1,
            "SDK cell {seed_num} must commit the reaction once (expected_seq={expected_seq})"
        );
        assert_eq!(found.comments[0].body, format!("c1-triage-{seed_num}"));
    }

    // Finally, verify Decision 4's rotation clause: "A rotation successor still replays."
    let (rot_org, rot_commit_seq) = prepare_reacted_redelivery(
        &mut seeder_client,
        &mut app_client,
        &mut agent_c1,
        5,
        "triage-rotated",
    )
    .await?;
    drop(agent_c1);
    let quiescent_for_rot = harness.root.join("quiescent-agent-rot");
    driver.stop();
    drop(agent_c2_rust);
    drop(seeder_client);
    drop(app_client);
    daemon.shutdown()?;
    copy_database_state(&harness, &quiescent_for_rot)?;

    let mut daemon = harness.start_daemon()?;
    let c1_rot_cred = harness.root.join("agent-c1-rotated.credential");
    let (code, rot_out, stderr) = harness.run_cli(
        &harness.root,
        &[
            "--config",
            harness.operator_config_path.to_str().ok_or("path")?,
            "capability",
            "rotate",
            c1_cap_id,
            "--database-path",
            quiescent_for_rot
                .join("riffdb.redb")
                .to_str()
                .ok_or("path")?,
            "--credential-output",
            c1_rot_cred.to_str().ok_or("path")?,
            "--revoke-old",
        ],
    )?;
    assert_eq!(code, 0, "rotate agent C1 failed: {rot_out} {stderr}");

    let mut agent_c1_rot = TicketDeskClient::new(
        harness.connect_stable().await?,
        harness.metadata_from_file(&c1_rot_cred)?,
        AttemptBudget::new(1).expect("budget"),
    );
    let rot_consumer = TriageTicketConsumer {
        parameters: TriageTicketParams {
            organization_id: rot_org.clone(),
        },
        consumer_name: "triage-rotated".to_owned(),
    };
    let rot_pulled = agent_c1_rot
        .next_triage_ticket(rot_consumer.clone(), 0)
        .await?;
    let [rot_item] = rot_pulled.items.as_slice() else {
        return Err(test_err("expected rotated successor to pull 1 item"));
    };
    let rot_replayed = agent_c1_rot
        .react_comment(
            &rot_consumer,
            rot_item,
            &CreateCommentInput {
                idempotency_key: "c1-react-5".to_owned(),
                organization_id: rot_org,
                comment_id: uuid_string(5005),
                ticket_id: uuid_string(4005),
                author_id: uuid_string(2005),
                body: "c1-triage-5".to_owned(),
            },
        )
        .await?;
    assert!(
        rot_replayed.replayed,
        "rotation successor must replay reaction"
    );
    assert_eq!(rot_replayed.commit_sequence, Some(rot_commit_seq));
    agent_c1_rot
        .ack_triage_ticket(&rot_consumer, rot_item)
        .await?;

    drop(agent_c1_rot);
    daemon.shutdown()?;
    Ok(())
}

async fn run_typescript_sibling_reaction(
    work_root: &Path,
    socket_path: &Path,
    identity_path: &Path,
    org_id: &str,
    author_id: &str,
    ticket_id: &str,
    comment_id: &str,
) -> TestResult<Value> {
    let repo = workspace_root();
    let ts_dir = work_root.join("ts-cell");
    fs::create_dir_all(&ts_dir)?;
    let ts_runtime_dist = repo.join("clients/typescript/runtime/dist/index.js");
    if !ts_runtime_dist.is_file() {
        let status = Command::new("npm")
            .args(["--prefix", "clients/typescript/runtime", "run", "build"])
            .current_dir(&repo)
            .stdout(Stdio::null())
            .status()?;
        if !status.success() {
            return Err(test_err("failed to build TypeScript runtime"));
        }
    }
    let tsc = repo.join("clients/typescript/runtime/node_modules/.bin/tsc");
    let ts_client_src = repo.join("examples/ticketdesk/web/src/generated/client.ts");
    let ts_out = ts_dir.join("dist");
    fs::create_dir_all(&ts_out)?;
    let compiled = Command::new(&tsc)
        .arg(&ts_client_src)
        .args([
            "--target",
            "ES2022",
            "--module",
            "NodeNext",
            "--moduleResolution",
            "NodeNext",
            "--strict",
            "--skipLibCheck",
            "--outDir",
        ])
        .arg(&ts_out)
        .output()?;
    if !compiled.status.success() {
        return Err(test_err(format!(
            "tsc failed: {}{}",
            String::from_utf8_lossy(&compiled.stdout),
            String::from_utf8_lossy(&compiled.stderr)
        )));
    }
    let runner_mjs = ts_dir.join("run.mjs");
    let script = r#"
import { readFile } from "node:fs/promises";
const runtime = await import(process.env.WP1029_TS_RUNTIME);
const generated = await import(process.env.WP1029_TS_CLIENT);
const rawId = JSON.parse(await readFile(process.env.WP1029_IDENTITY, "utf8"));
const identity = { ...rawId, contractVersion: BigInt(rawId.contractVersion) };
const driver = await runtime.DriverApplicationTransport.connect({
  socketPath: process.env.WP1029_SOCKET,
  identity,
});
try {
  const transport = new runtime.DriverGeneratedApplicationTransport(driver);
  const reactive = new generated.TicketDeskReactiveClient(transport);
  const params = { organization_id: process.env.WP1029_ORG };
  const consumer = "triage-ts";
  const batch = await reactive.nextTriageTicket(params, consumer, 0);
  if (batch.items.length !== 1) {
    throw new Error(`expected 1 item, got ${batch.items.length}`);
  }
  const item = batch.items[0];
  let code = null;
  let diagnostic = null;
  let replayed = null;
  try {
    const res = await reactive.reactComment(params, consumer, item, {
      idempotency_key: "c1-react-2",
      organization_id: process.env.WP1029_ORG,
      comment_id: process.env.WP1029_COMMENT,
      ticket_id: process.env.WP1029_TICKET,
      author_id: process.env.WP1029_AUTHOR,
      body: "c1-triage-2",
    });
    replayed = res.replayed;
  } catch (err) {
    code = err?.details?.code ?? err?.code ?? null;
    diagnostic = err?.details?.idempotencyDiagnostic ?? err?.idempotencyDiagnostic ?? null;
  }
  const after = await reactive.nextTriageTicket(params, consumer, 0);
  const status = await reactive.triageTicketStatus(params, consumer);
  console.log("wp1029-ts-report\t" + JSON.stringify({
    code,
    diagnostic,
    replayed,
    remaining_items: after.items.length,
    live_leases: status === undefined ? null : Number(status.liveLeases),
  }));
} finally {
  await driver.shutdown();
}
"#;
    fs::write(&runner_mjs, script)?;

    let mut cmd = Command::new("node");
    cmd.arg(&runner_mjs)
        .env("WP1029_TS_RUNTIME", &ts_runtime_dist)
        .env("WP1029_TS_CLIENT", ts_out.join("client.js"))
        .env("WP1029_IDENTITY", identity_path)
        .env("WP1029_SOCKET", socket_path)
        .env("WP1029_ORG", org_id)
        .env("WP1029_AUTHOR", author_id)
        .env("WP1029_TICKET", ticket_id)
        .env("WP1029_COMMENT", comment_id);
    let output = tokio::task::spawn_blocking(move || cmd.output()).await??;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find_map(|l| l.strip_prefix("wp1029-ts-report\t"))
        .ok_or_else(|| {
            test_err(format!(
                "TypeScript runner produced no report ({}): {stdout}{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ))
        })?;
    Ok(serde_json::from_str(line)?)
}

async fn run_python_sibling_reaction(
    harness: &Harness,
    credential_path: &Path,
    org_id: &str,
    author_id: &str,
    ticket_id: &str,
    comment_id: &str,
) -> TestResult<Value> {
    let repo = workspace_root();
    let py_dir = harness.root.join("py-cell");
    let py_pkg = py_dir.join("riffdb_application");
    fs::create_dir_all(&py_pkg)?;
    let runtime_src = repo.join("clients/python/runtime/src/riffdb_application");
    for name in ["__init__.py", "_binding.py", "operator.py"] {
        fs::copy(runtime_src.join(name), py_pkg.join(name))?;
    }
    fs::copy(&harness.bins.python_native, py_pkg.join("_native.so"))?;

    let runner_py = py_dir.join("run.py");
    let script = r#"
import asyncio
import json
import os
from uuid import UUID
from riffdb_application import (
    AsyncApplicationTransport,
    AttemptBudget,
    BearerCredential,
    CallMetadata,
    DatabaseAlias,
    RiffDbApplicationError,
    VerifiedTlsConfig,
)
from client import (
    AsyncTicketDeskReactiveClient,
    CreateCommentInput,
    TriageTicketParams,
)

async def main():
    metadata = CallMetadata.authenticated(
        BearerCredential.from_protected_file(os.environ["WP1029_CREDENTIAL"])
    ).with_database(DatabaseAlias("default"))
    transport = await AsyncApplicationTransport.connect_verified_tls(
        VerifiedTlsConfig(
            endpoint=os.environ["WP1029_ENDPOINT"],
            trust_root=os.environ["WP1029_CA"],
            server_name=os.environ["WP1029_LOOPBACK"],
            pool_connections=1,
            streams_per_connection=4,
        ),
        metadata,
    )
    try:
        client = AsyncTicketDeskReactiveClient(transport, AttemptBudget(1))
        params = TriageTicketParams(organization_id=UUID(os.environ["WP1029_ORG"]))
        consumer = "triage-py"
        item = await client.next_triage_ticket(params, consumer, maximum_wait_nanos=0)
        if item is None:
            raise RuntimeError("expected 1 item in Python")
        code = None
        diagnostic = None
        replayed = None
        try:
            res = await client.react_comment(
                params,
                consumer,
                item,
                CreateCommentInput(
                    idempotency_key="c1-react-3",
                    organization_id=UUID(os.environ["WP1029_ORG"]),
                    comment_id=UUID(os.environ["WP1029_COMMENT"]),
                    ticket_id=UUID(os.environ["WP1029_TICKET"]),
                    author_id=UUID(os.environ["WP1029_AUTHOR"]),
                    body="c1-triage-3",
                ),
            )
            replayed = res.replayed
        except RiffDbApplicationError as err:
            code = err.details.code.value
            diagnostic = getattr(err.details, "idempotency_diagnostic", None)
        after = await client.next_triage_ticket(params, consumer, maximum_wait_nanos=0)
        status = await client.triage_ticket_status(params, consumer)
        print("wp1029-py-report\t" + json.dumps({
            "code": code,
            "diagnostic": diagnostic,
            "replayed": replayed,
            "remaining_none": after is None,
            "live_leases": None if status is None else status.get("live_leases"),
        }))
    finally:
        await transport.close()

asyncio.run(main())
"#;
    fs::write(&runner_py, script)?;
    let python_path = std::env::join_paths([
        py_dir.clone(),
        repo.join("examples/ticketdesk/generated/python"),
    ])?;

    let mut cmd = Command::new("python3");
    cmd.arg(&runner_py)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("PYTHONPATH", python_path)
        .env("WP1029_CREDENTIAL", credential_path)
        .env("WP1029_ENDPOINT", &harness.endpoint)
        .env("WP1029_LOOPBACK", LOOPBACK.to_string())
        .env("WP1029_CA", &harness.ca_pem)
        .env("WP1029_ORG", org_id)
        .env("WP1029_AUTHOR", author_id)
        .env("WP1029_TICKET", ticket_id)
        .env("WP1029_COMMENT", comment_id);
    let output = tokio::task::spawn_blocking(move || cmd.output()).await??;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find_map(|l| l.strip_prefix("wp1029-py-report\t"))
        .ok_or_else(|| {
            test_err(format!(
                "Python runner produced no report ({}): {stdout}{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ))
        })?;
    Ok(serde_json::from_str(line)?)
}

async fn run_go_sibling_reaction(
    work_root: &Path,
    socket_path: &Path,
    identity_path: &Path,
    org_id: &str,
    author_id: &str,
    ticket_id: &str,
    comment_id: &str,
) -> TestResult<Value> {
    let repo = workspace_root();
    let go_dir = work_root.join("go-cell");
    fs::create_dir_all(go_dir.join("generated"))?;
    fs::copy(
        repo.join("examples/ticketdesk/generated/go/client.go"),
        go_dir.join("generated/client.go"),
    )?;
    fs::write(
        go_dir.join("go.mod"),
        format!(
            "module riffdb.dev/wp1029-cell\n\ngo 1.24\n\nrequire riffdb.dev/application v0.0.0\n\nreplace riffdb.dev/application => {}\n",
            repo.join("clients/go/runtime").display()
        ),
    )?;
    fs::create_dir_all(go_dir.join("cmd/cell"))?;
    let go_src = r#"package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"time"

	riffdb "riffdb.dev/application"
	ticketdesk "riffdb.dev/wp1029-cell/generated"
)

type itemReactor interface {
	ReactComment(context.Context, ticketdesk.ContextualWorkItem[ticketdesk.TicketEventsEvent], ticketdesk.CreateCommentInput) (ticketdesk.CommandResult[ticketdesk.CreateCommentOutcome], error)
}

type reactionReactor interface {
	ReactComment(context.Context, ticketdesk.ContextualReaction, ticketdesk.CreateCommentInput) (ticketdesk.CommandResult[ticketdesk.CreateCommentOutcome], error)
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	idBytes, err := os.ReadFile(os.Getenv("WP1029_IDENTITY"))
	if err != nil {
		panic(err)
	}
	var identity riffdb.Identity
	if err := json.Unmarshal(idBytes, &identity); err != nil {
		panic(err)
	}
	session, err := riffdb.Connect(ctx, os.Getenv("WP1029_SOCKET"), identity)
	if err != nil {
		panic(err)
	}
	defer session.Close()
	client, err := ticketdesk.NewClient(session, 1)
	if err != nil {
		panic(err)
	}
	triage := client.TriageTicket(ticketdesk.TriageTicketParams{OrganizationId: os.Getenv("WP1029_ORG")}, "triage-go")
	batch, err := triage.Next(ctx, 0)
	if err != nil {
		panic(err)
	}
	if len(batch.Items) != 1 {
		panic(fmt.Sprintf("expected 1 item, got %d", len(batch.Items)))
	}
	item := batch.Items[0]
	input := ticketdesk.CreateCommentInput{
		IdempotencyKey: "c1-react-4",
		OrganizationId: os.Getenv("WP1029_ORG"),
		CommentId:      os.Getenv("WP1029_COMMENT"),
		TicketId:       os.Getenv("WP1029_TICKET"),
		AuthorId:       os.Getenv("WP1029_AUTHOR"),
		Body:           "c1-triage-4",
	}
	var res ticketdesk.CommandResult[ticketdesk.CreateCommentOutcome]
	if ir, ok := any(triage).(itemReactor); ok {
		res, err = ir.ReactComment(ctx, item, input)
	} else if rr, ok := any(triage).(reactionReactor); ok {
		res, err = rr.ReactComment(ctx, item.AvailableReactions[0], input)
	} else {
		panic("unexpected ReactComment signature")
	}
	var code any
	var diagnostic any
	var replayed any
	if err != nil {
		var appErr *riffdb.ApplicationError
		if errors.As(err, &appErr) {
			code = appErr.Details.Code
			field := reflect.ValueOf(appErr.Details).FieldByName("IdempotencyDiagnostic")
			if field.IsValid() && field.Kind() == reflect.String && field.String() != "" {
				diagnostic = field.String()
			}
		} else {
			code = err.Error()
		}
	} else {
		replayed = res.Replayed
	}
	after, err := triage.Next(ctx, 0)
	if err != nil {
		panic(err)
	}
	status, err := triage.Status(ctx)
	if err != nil {
		panic(err)
	}
	var liveLeases any
	if status != nil {
		liveLeases = status.LiveLeases
	}
	report, _ := json.Marshal(map[string]any{
		"code":            code,
		"diagnostic":      diagnostic,
		"replayed":        replayed,
		"remaining_items": len(after.Items),
		"live_leases":     liveLeases,
	})
	fmt.Printf("wp1029-go-report\t%s\n", string(report))
}
"#;
    fs::write(go_dir.join("cmd/cell/main.go"), go_src)?;
    let go_bin = go_dir.join("wp1029-go-cell");
    let go_cache =
        std::env::var_os("GOCACHE").map_or_else(|| work_root.join("go-cache"), PathBuf::from);
    let go_path =
        std::env::var_os("GOPATH").map_or_else(|| work_root.join("go-path"), PathBuf::from);
    let go_dir_build = go_dir.clone();
    let go_bin_build = go_bin.clone();
    let built = tokio::task::spawn_blocking(move || {
        Command::new("go")
            .current_dir(&go_dir_build)
            .env("GOCACHE", &go_cache)
            .env("GOPATH", &go_path)
            .env("GOPROXY", "off")
            .env("GOFLAGS", "-buildvcs=false")
            .args(["build", "-o"])
            .arg(&go_bin_build)
            .arg("./cmd/cell")
            .output()
    })
    .await??;
    if !built.status.success() {
        return Err(test_err(format!(
            "go build failed: {}",
            String::from_utf8_lossy(&built.stderr)
        )));
    }

    let mut cmd = Command::new(&go_bin);
    cmd.env("WP1029_IDENTITY", identity_path)
        .env("WP1029_SOCKET", socket_path)
        .env("WP1029_ORG", org_id)
        .env("WP1029_AUTHOR", author_id)
        .env("WP1029_TICKET", ticket_id)
        .env("WP1029_COMMENT", comment_id);
    let output = tokio::task::spawn_blocking(move || cmd.output()).await??;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find_map(|l| l.strip_prefix("wp1029-go-report\t"))
        .ok_or_else(|| {
            test_err(format!(
                "Go runner produced no report ({}): {stdout}{}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ))
        })?;
    Ok(serde_json::from_str(line)?)
}

fn snapshot_directory_files(dir: &Path) -> TestResult<Vec<(OsString, Vec<u8>)>> {
    let mut rows = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.path().is_file() {
            rows.push((entry.file_name(), fs::read(entry.path())?));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

/// Stamps `db_path` with `epoch 2, layout 1, minimum reader 7, writer 7` (the
/// previous writer identity right before `WP-1029` advances to writer 8).
fn stamp_writer_7_markers(db_path: &Path) -> TestResult<()> {
    let epoch = AlphaFormatEpoch::new(2).ok_or("epoch 2")?;
    let marker = DurableFormatMarker::new(
        epoch,
        1,
        DurableFormatReaderVersion::new(7).ok_or("reader 7")?,
        DurableFormatWriter::new(7),
    );
    assert_eq!(
        marker.identity(),
        DurableFormatIdentity::new(epoch, DurableFormatWriter::new(7))
    );
    fs::write(
        durable_format_marker_path(db_path),
        encode_durable_format_marker(marker),
    )?;
    fs::write(
        durable_format_fence_marker_path(db_path),
        encode_durable_format_marker_v1(current_durable_format_fence_marker()),
    )?;
    Ok(())
}

/// OBL-0429-4: A store, and a backup, written under the previous writer
/// identity are refused before engine open with `RDB-FORMAT-0101`
/// `unsupported_format`, action `create_new_database`, and every file is
/// unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007, DRV-001, CTX-005
async fn a_store_written_under_the_previous_writer_identity_is_refused() -> TestResult<()> {
    let harness = Harness::new("obl-0429-4")?;

    // Initialize a valid database through a real `riffdbd`, stop cleanly, and
    // create a real backup stamped with the previous writer identity (`writer 7`).
    let mut seed_daemon = harness.start_daemon()?;
    let _bootstrap_id = harness.bootstrap_operator()?;
    seed_daemon.shutdown()?;

    let epoch = AlphaFormatEpoch::new(2).ok_or("epoch 2")?;
    let writer_7_marker = DurableFormatMarker::new(
        epoch,
        1,
        DurableFormatReaderVersion::new(7).ok_or("reader 7")?,
        DurableFormatWriter::new(7),
    );
    assert_eq!(
        writer_7_marker.identity(),
        DurableFormatIdentity::new(epoch, DurableFormatWriter::new(7))
    );

    let backup_dir = harness.root.join("writer7-backup");
    let build = BackupBuildMetadataV1::new(
        "0.2.5",
        "0123456789abcdef",
        "rustc",
        1,
        vec!["obl-0429-4".to_owned()],
    )?;
    riffdb_storage_redb::create_compatible_backup_fixture(
        &harness.database_path,
        &backup_dir,
        &build,
        Some(writer_7_marker),
    )?;

    // 1. Writer-7 store directory refused by `riffdbd` before engine open.
    let store_dir = harness.root.join("writer7-store");
    fs::create_dir_all(&store_dir)?;
    fs::set_permissions(&store_dir, fs::Permissions::from_mode(0o700))?;
    let store_db = store_dir.join("app.redb");
    // Deliberately non-redb payload bytes so any attempt to open redb before
    // format preflight would fail as engine corruption rather than RDB-FORMAT-0101!
    fs::write(&store_db, b"writer-7-unopened-store-bytes")?;
    stamp_writer_7_markers(&store_db)?;
    let store_before = snapshot_directory_files(&store_dir)?;

    let w7_port = reserve_ephemeral_port()?;
    let w7_mcp = reserve_ephemeral_port()?;
    let w7_toml = harness.root.join("writer7-riffdbd.toml");
    let w7_cfg = format!(
        "[server]\n\
         database = {:?}\n\
         environment = \"development\"\n\
         audience = {:?}\n\
         mcp_listen = \"{LOOPBACK}:{w7_mcp}\"\n\
         mcp_origins = [\"http://{LOOPBACK}:3000\"]\n\
         capability_keys = {:?}\n\
         idempotency_keys = {:?}\n\
         \n\
         [server.application_listener]\n\
         mode = \"direct_tls\"\n\
         listen = \"{LOOPBACK}:{w7_port}\"\n\
         public_endpoint = \"https://{LOOPBACK}:{w7_port}\"\n\
         certificate_chain = {:?}\n\
         private_key = {:?}\n\
         \n\
         [maintenance]\n\
         backup_root = {:?}\n\
         projections_root = {:?}\n",
        store_db,
        AUDIENCE,
        harness.root.join("capability.keys"),
        harness.root.join("idempotency.keys"),
        harness.root.join("server.pem"),
        harness.root.join("server.key"),
        harness.root.join("backups"),
        store_dir.join("projections"),
    );
    write_mode(&w7_toml, w7_cfg.as_bytes(), 0o600)?;

    let daemon_out = Command::new(&harness.bins.riffdbd)
        .arg("--config")
        .arg(&w7_toml)
        .stdin(Stdio::null())
        .output()?;
    assert!(
        !daemon_out.status.success(),
        "riffdbd must refuse a writer-7 store before engine open"
    );
    let daemon_diag = format!(
        "{}{}",
        String::from_utf8_lossy(&daemon_out.stdout),
        String::from_utf8_lossy(&daemon_out.stderr)
    );
    for needle in [
        "RDB-FORMAT-0101",
        "unsupported_format",
        "retained=alpha-2.7",
        "action=create_new_database",
    ] {
        assert!(
            daemon_diag.contains(needle),
            "expected {needle:?} from riffdbd on writer-7 store, got: {daemon_diag}"
        );
    }
    assert_eq!(
        snapshot_directory_files(&store_dir)?,
        store_before,
        "riffdbd format refusal must leave every store file unchanged"
    );

    // 2. Writer-7 backup refused before engine open with `RDB-FORMAT-0101`
    //    `unsupported_format`, action `create_new_database`, leaving both the
    //    backup directory and target directory unchanged.
    let backup_before = snapshot_directory_files(&backup_dir)?;
    let restore_target_dir = harness.root.join("restore-target");
    fs::create_dir_all(&restore_target_dir)?;
    let restore_target_db = restore_target_dir.join("restored.redb");
    let target_before = snapshot_directory_files(&restore_target_dir)?;

    let refused = riffdb_storage_redb::RedbOfflineRestore::bind(&backup_dir, &restore_target_db)
        .restore_offline_backup(OfflineRestoreOverwritePolicyV1::ExplicitlyAllowDestructive)
        .expect_err("writer-7 backup restore must be refused before engine open");
    assert_eq!(refused.kind(), StorageErrorKind::IncompatibleFormat);
    assert_eq!(
        refused.remedy().map(|remedy| remedy.as_str()),
        Some("create_new_database")
    );
    let restore_diag = refused.to_string();
    for needle in [
        "RDB-FORMAT-0101",
        "unsupported_format",
        "retained=alpha-2.7",
        "action=create_new_database",
    ] {
        assert!(
            restore_diag.contains(needle),
            "expected {needle:?} on writer-7 backup restore, got: {restore_diag}"
        );
    }
    assert!(
        !restore_target_db.exists(),
        "refused backup restore must not create target database"
    );
    assert_eq!(
        snapshot_directory_files(&backup_dir)?,
        backup_before,
        "backup restore refusal must leave every backup file unchanged"
    );
    assert_eq!(
        snapshot_directory_files(&restore_target_dir)?,
        target_before,
        "backup restore refusal must leave target directory unchanged"
    );
    Ok(())
}

/// OBL-0429-5: Through a real riffdbd, `CreateCapability` naming a predecessor
/// with an unequal grant, one that already has a successor, or one revoked for
/// a reason other than `Replaced` is refused `InvalidArgument` and creates
/// nothing; a predecessor of another principal or tenant is refused the same
/// way, and an expired predecessor with an equal grant is accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// req: RAP-007, DRV-001, CTX-005
async fn a_rotation_with_unequal_grants_or_a_second_successor_is_refused() -> TestResult<()> {
    let harness = Harness::new("obl-0429-5")?;
    let mut daemon = harness.start_daemon()?;
    let bootstrap_cap_id = harness.bootstrap_operator()?;
    let operator_token = fs::read_to_string(&harness.operator_credential_path)?
        .trim()
        .to_owned();

    let mut admin = harness.connect_grpc().await?;
    let admin_meta = harness.metadata_from_file(&harness.operator_credential_path)?;
    let schema = deploy_lineage_schema(&mut admin, &admin_meta).await?;

    let base_grant = full_note_grant(&schema, PRINCIPAL_A)?;
    let tenant_grant = {
        let mut g = base_grant.clone();
        g.tenant_scope = Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::TenantId("tenant-alpha".to_owned())),
        });
        g
    };

    let create_base = async |client: &mut RiffDbClient,
                             principal: &str,
                             grant: v1::CapabilityGrant|
           -> TestResult<Vec<u8>> {
        let cap_id = generate_capability_id()?.into_bytes().to_vec();
        let resp = client
            .create_capability(
                v1::CreateCapabilityRequest {
                    request_id: generate_request_id()?.into_bytes().to_vec(),
                    mode: v1::CapabilityCreateMode::Normal as i32,
                    capability_id: cap_id.clone(),
                    principal_id: principal.to_owned(),
                    actor_kind: v1::ActorKind::Service as i32,
                    requested_lifetime_seconds: 3600,
                    audiences: vec![AUDIENCE.to_owned()],
                    grant: Some(grant),
                    rotates_capability_id: None,
                },
                &admin_meta,
            )
            .await?;
        assert!(matches!(
            resp.result,
            Some(v1::create_capability_response::Result::Normal(
                v1::NormalCreateCapabilityResult {
                    result: Some(v1::normal_create_capability_result::Result::Created(_))
                }
            ))
        ));
        Ok(cap_id)
    };

    let pred_active = create_base(&mut admin, PRINCIPAL_A, base_grant.clone()).await?;
    let pred_tenant = create_base(&mut admin, PRINCIPAL_A, tenant_grant.clone()).await?;
    let pred_revoked_compromised = create_base(&mut admin, PRINCIPAL_A, base_grant.clone()).await?;
    let pred_revoked_replaced = create_base(&mut admin, PRINCIPAL_A, base_grant.clone()).await?;

    admin
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id: generate_request_id()?.into_bytes().to_vec(),
                capability_id: pred_revoked_compromised.clone(),
                reason: v1::RevocationReason::SuspectedCompromise as i32,
            },
            &admin_meta,
        )
        .await?;
    admin
        .revoke_capability(
            v1::RevokeCapabilityRequest {
                request_id: generate_request_id()?.into_bytes().to_vec(),
                capability_id: pred_revoked_replaced.clone(),
                reason: v1::RevocationReason::Replaced as i32,
            },
            &admin_meta,
        )
        .await?;

    // Seed an authentically expired predecessor `expired_cap_id` (expires_at in the past)
    // without sleeping, via the real storage capability repository while stopped.
    drop(admin);
    daemon.shutdown()?;
    let expired_cap_id = generate_capability_id()?;
    let expired_bearer = {
        let ports = open_stopped_database(&harness.database_path)?;
        let active_template = ports
            .read_capability(CapabilityId::from_bytes(
                pred_active.as_slice().try_into()?,
            )?)?
            .ok_or("missing pred_active in store")?;
        let operator_record = ports
            .read_capability(bootstrap_cap_id)?
            .ok_or("missing bootstrap operator in store")?;
        let authorizer = AuditPrincipalV1::new(
            operator_record.principal_id().clone(),
            operator_record.actor_kind(),
            operator_record.capability_id(),
            operator_record.revision(),
        );
        let keys = CapabilityDigestKeyProvider::parse_document(CAPABILITY_KEY_DOCUMENT)?;
        let issued_token = issue_capability_token(&SystemEntropy, &keys)?;
        let req_id = RequestId::from_bytes(generate_request_id()?.into_bytes())?;
        let requested = riffdb_storage_api::CapabilityRequestedRecordV1::new(
            active_template.database_id(),
            active_template.environment().clone(),
            active_template.principal_id().clone(),
            active_template.actor_kind(),
            NonZeroU32::new(60).expect("60s"),
            active_template.audiences().to_vec(),
            active_template.grant().clone(),
        )?;
        let candidate = CapabilityCreateCandidateV1::new(
            expired_cap_id,
            req_id,
            requested.clone(),
            issued_token.digest(),
            authorizer.clone(),
            None,
        );
        let (awaiting, _obs) = ports
            .begin_capability_create(candidate)?
            .read_transaction_current()?;
        let intent = CapabilityCreateIntentV1::new(
            expired_cap_id,
            req_id,
            requested,
            issued_token.digest(),
            Timestamp::new(1_700_000_000, 0)?,
            Timestamp::new(1_700_000_060, 0)?,
            authorizer,
            None,
        )?;
        assert!(matches!(
            awaiting.commit_create(intent)?,
            CapabilityCreateResult::Created { .. }
        ));
        std::str::from_utf8(issued_token.text().expose_secret())?.to_owned()
    };

    let mut daemon = harness.start_daemon()?;
    let mut admin = harness.connect_grpc().await?;

    // Prove `expired_cap_id` is genuinely seen as expired by riffdbd right now!
    let expired_meta = harness.metadata_from_token(&expired_bearer)?;
    let expired_attempt = admin
        .execute(
            build_execute_write_note("expired-probe", 9, 90, PRINCIPAL_A, "nope")?,
            &expired_meta,
        )
        .await;
    assert!(
        expired_attempt.is_err(),
        "expired predecessor credential must be rejected for operations"
    );

    // Build unequal grant mutations covering scope, command, query, view, stream,
    // row-policy, and field-visibility!
    let mut pk_builder = PartitionKeyBuilder::new(AggregateTypeId::first());
    pk_builder.push_uuid(&uuid_bytes(1))?;
    let partition_key_bytes = pk_builder.finish()?.as_bytes().to_vec();
    let unequal_partition_scope = {
        let mut g = base_grant.clone();
        g.partition_scope = Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::Explicit(
                v1::ExplicitPartitionScope {
                    partitions: vec![v1::ScopedPartition {
                        contract_lineage: schema.lineage.clone(),
                        partition_key: partition_key_bytes,
                    }],
                },
            )),
        });
        g
    };
    let unequal_command = {
        let mut g = base_grant.clone();
        g.permissions.retain(|p| {
            !matches!(
                p.permission,
                Some(v1::capability_permission::Permission::InvokeCommand(ref cmd))
                    if cmd.stable_id == schema.update_note_id
            )
        });
        g
    };
    let unequal_query = {
        let mut g = base_grant.clone();
        g.permissions.retain(|p| {
            !matches!(
                p.permission,
                Some(v1::capability_permission::Permission::ExecuteNamedQuery(_))
            )
        });
        g
    };
    let unequal_view = {
        let mut g = base_grant.clone();
        g.permissions.retain(|p| {
            !matches!(
                p.permission,
                Some(v1::capability_permission::Permission::ReadEntity(_))
            )
        });
        g
    };
    let unequal_stream = {
        let mut g = base_grant.clone();
        g.permissions.retain(|p| {
            !matches!(
                p.permission,
                Some(v1::capability_permission::Permission::ConsumeEventStream(_))
            )
        });
        g
    };
    let unequal_row_policy = {
        let mut g = base_grant.clone();
        g.row_policy.as_mut().expect("row_policy").policies[0]
            .operations
            .pop();
        g
    };
    let unequal_field_visibility = {
        let mut g = base_grant.clone();
        g.field_visibility[0].secret_field_ids = vec![schema.note_secret_field_id];
        g
    };
    let unequal_tenant = {
        let mut g = tenant_grant.clone();
        g.tenant_scope = Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::TenantId("tenant-beta".to_owned())),
        });
        g
    };

    let submit_rotation =
        async |new_cap_id: Vec<u8>,
               predecessor_id: Vec<u8>,
               principal: &str,
               grant: v1::CapabilityGrant|
               -> TestResult<Result<v1::CreateCapabilityResponse, tonic::Status>> {
            let base = v1::CreateCapabilityRequest {
                request_id: generate_request_id()?.into_bytes().to_vec(),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: new_cap_id,
                principal_id: principal.to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(grant),
                rotates_capability_id: Some(predecessor_id),
            };
            let payload = base.encode_to_vec();
            match harness
                .raw_unary(
                    "/riffdb.v1.AdminService/CreateCapability",
                    &operator_token,
                    payload,
                )
                .await?
            {
                Ok(bytes) => Ok(Ok(decode_public_message(&bytes)?)),
                Err(status) => Ok(Err(status)),
            }
        };

    let refused_cases: Vec<(&str, Vec<u8>, &str, v1::CapabilityGrant)> = vec![
        (
            "nonexistent predecessor",
            generate_capability_id()?.into_bytes().to_vec(),
            PRINCIPAL_A,
            base_grant.clone(),
        ),
        (
            "different principal",
            pred_active.clone(),
            PRINCIPAL_B,
            base_grant.clone(),
        ),
        (
            "different tenant",
            pred_tenant.clone(),
            PRINCIPAL_A,
            unequal_tenant,
        ),
        (
            "unequal partition scope",
            pred_active.clone(),
            PRINCIPAL_A,
            unequal_partition_scope,
        ),
        (
            "unequal command grant",
            pred_active.clone(),
            PRINCIPAL_A,
            unequal_command,
        ),
        (
            "unequal query grant",
            pred_active.clone(),
            PRINCIPAL_A,
            unequal_query,
        ),
        (
            "unequal view/entity grant",
            pred_active.clone(),
            PRINCIPAL_A,
            unequal_view,
        ),
        (
            "unequal stream grant",
            pred_active.clone(),
            PRINCIPAL_A,
            unequal_stream,
        ),
        (
            "unequal row-policy grant",
            pred_active.clone(),
            PRINCIPAL_A,
            unequal_row_policy,
        ),
        (
            "unequal field-visibility grant",
            pred_active.clone(),
            PRINCIPAL_A,
            unequal_field_visibility,
        ),
        (
            "revoked for reason other than Replaced",
            pred_revoked_compromised.clone(),
            PRINCIPAL_A,
            base_grant.clone(),
        ),
    ];

    let mut refused_ids = Vec::new();
    for (label, pred, principal, grant) in refused_cases {
        let candidate_id = generate_capability_id()?.into_bytes().to_vec();
        let status = submit_rotation(candidate_id.clone(), pred, principal, grant)
            .await?
            .expect_err(&format!(
                "{label}: rotation must be refused InvalidArgument"
            ));
        assert_eq!(
            status.code(),
            tonic::Code::InvalidArgument,
            "{label}: expected InvalidArgument, got {status:?}"
        );
        refused_ids.push(candidate_id);
    }

    // Self-rotation (`rotates_capability_id == capability_id`) is also refused InvalidArgument.
    let self_id = generate_capability_id()?.into_bytes().to_vec();
    let self_status = submit_rotation(
        self_id.clone(),
        self_id.clone(),
        PRINCIPAL_A,
        base_grant.clone(),
    )
    .await?
    .expect_err("self-rotation must be refused InvalidArgument");
    assert_eq!(self_status.code(), tonic::Code::InvalidArgument);
    refused_ids.push(self_id);

    // Valid rotation of `pred_active` succeeds, and a SECOND successor naming `pred_active`
    // is refused `InvalidArgument` creating nothing!
    let first_succ_id = generate_capability_id()?.into_bytes().to_vec();
    let first_succ = submit_rotation(
        first_succ_id.clone(),
        pred_active.clone(),
        PRINCIPAL_A,
        base_grant.clone(),
    )
    .await?
    .map_err(|status| test_err(format!("valid rotation of pred_active failed: {status:?}")))?;
    assert!(matches!(
        first_succ.result,
        Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(v1::normal_create_capability_result::Result::Created(_))
            }
        ))
    ));

    // Idempotent retry of the exact same `(first_succ_id, pred_active)` returns
    // `AlreadyCreatedTokenUnavailable`.
    let retry_succ = submit_rotation(
        first_succ_id,
        pred_active.clone(),
        PRINCIPAL_A,
        base_grant.clone(),
    )
    .await?
    .map_err(|status| test_err(format!("idempotent rotation retry failed: {status:?}")))?;
    assert!(matches!(
        retry_succ.result,
        Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(
                    v1::normal_create_capability_result::Result::AlreadyCreatedTokenUnavailable(_)
                )
            }
        ))
    ));

    // Second successor for `pred_active` is refused `InvalidArgument`.
    let second_succ_id = generate_capability_id()?.into_bytes().to_vec();
    let second_status = submit_rotation(
        second_succ_id.clone(),
        pred_active.clone(),
        PRINCIPAL_A,
        base_grant.clone(),
    )
    .await?
    .expect_err("second successor must be refused InvalidArgument");
    assert_eq!(second_status.code(), tonic::Code::InvalidArgument);
    refused_ids.push(second_succ_id);

    // Predecessor revoked with `Replaced` (and no successor yet) is accepted once,
    // and refused for a second successor.
    let replaced_succ_id = generate_capability_id()?.into_bytes().to_vec();
    let replaced_succ = submit_rotation(
        replaced_succ_id,
        pred_revoked_replaced.clone(),
        PRINCIPAL_A,
        base_grant.clone(),
    )
    .await?
    .map_err(|status| test_err(format!("Replaced predecessor rotation failed: {status:?}")))?;
    assert!(matches!(
        replaced_succ.result,
        Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(v1::normal_create_capability_result::Result::Created(_))
            }
        ))
    ));
    let replaced_second_id = generate_capability_id()?.into_bytes().to_vec();
    let replaced_second_status = submit_rotation(
        replaced_second_id.clone(),
        pred_revoked_replaced,
        PRINCIPAL_A,
        base_grant.clone(),
    )
    .await?
    .expect_err("Replaced predecessor second successor must be refused");
    assert_eq!(replaced_second_status.code(), tonic::Code::InvalidArgument);
    refused_ids.push(replaced_second_id);

    // Expired predecessor with an equal grant IS accepted!
    let expired_succ_id = generate_capability_id()?.into_bytes().to_vec();
    let expired_succ = submit_rotation(
        expired_succ_id,
        expired_cap_id.into_bytes().to_vec(),
        PRINCIPAL_A,
        base_grant.clone(),
    )
    .await?
    .map_err(|status| {
        test_err(format!(
            "expired predecessor with equal grant must be accepted, got: {status:?}, daemon: {}",
            daemon.collect_failure_stderr()
        ))
    })?;
    assert!(matches!(
        expired_succ.result,
        Some(v1::create_capability_response::Result::Normal(
            v1::NormalCreateCapabilityResult {
                result: Some(v1::normal_create_capability_result::Result::Created(_))
            }
        ))
    ));

    // Confirm every refused rotation created nothing in `CAPABILITIES`!
    drop(admin);
    daemon.shutdown()?;
    {
        let ports = open_stopped_database(&harness.database_path)?;
        for id_bytes in refused_ids {
            let cap_id = CapabilityId::from_bytes(id_bytes.as_slice().try_into()?)?;
            assert!(
                ports.read_capability(cap_id)?.is_none(),
                "refused rotation created a capability record for {cap_id}"
            );
        }
    }
    Ok(())
}

#[path = "capability_lineage_outcomes/role_bound_rotation.rs"]
mod role_bound_rotation;
