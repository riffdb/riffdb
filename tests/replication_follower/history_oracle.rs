//! A real primary and follower, driven through public APIs, recorded with
//! the client history recorder and checked by the consistency oracle in both
//! modes (END-021, ADR-0385 decisions 12 to 16). Only the checkpoint's
//! per-node digests read the stopped stores: the follower has no export.
//!
//! Two writers append unique elements to three per-key logs on the primary;
//! a reader takes linearizable reads at the primary, causal reads at the
//! follower with the writers' latest tokens, and available reads at the
//! follower. Between two load phases the follower restarts (a recorded
//! fault) while one acknowledged append is retried with its idempotency key
//! and one key is reused with a different input. Every key's same-key
//! outcome lookup is recorded, then a one-primary probe round writes to both
//! nodes. The final quiescent checkpoint pages every log from both nodes at
//! one token, stops both, and takes each node's applied frontier and content
//! digest from its own store, independently of the paged logs, comparing
//! content at the primary's head (see [`checkpoint_nodes`]). The clean
//! history passes; the same history with a planted lost write, stale read,
//! dirty read, duplicate, diverged replica, or disagreeing lookup fails with
//! that class.
// req: END-015, END-021, REP-004

use super::support::*;
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, AttemptBudget, CallMetadata,
    ClientError, NamedQuery, NamedQueryResult, QueryOptions, RiffDbClient, StableApplicationClient,
    app_v1, v1,
};
use riffdb_errors::ApplicationErrorCode;
use riffdb_storage_api::ChangelogHistoryPointV3;
use riffdb_testkit::model::AuthoritativeNamespaceModel;
use riffdb_testkit::scratch::ScratchDir;
use riffdb_testkit_server::history::record::{
    Checkpoint, CheckpointNode, DatabaseProfile, Fault, FaultClass, HISTORY_CLOCK, HISTORY_SCHEMA,
    Header, Language, LogChunk, Lookup, Probe, Profile, Read, ReadPolicy, Record, Recovered,
    ResultClass, TailEntry, Write,
};
use riffdb_testkit_server::history::recorder::{Recorder, hex, monotonic_ns};
use riffdb_testkit_server::history::{
    Config, Report, ViolationClass as V, check_complete, check_continuous, classify,
};
use riffdb_testkit_server::process::ChildProcessController;
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

const LINEAGE: &str = "HistoryAppend";
const CONTRACT: &str = "contract HistoryAppend version 1 {
  entity AppendLog {
    key (organization_id: uuid, log_id: uuid)
    field length: u64
  }

  entity AppendElement {
    key (organization_id: uuid, log_id: uuid, element_id: uuid)
    field position: u64
    index by_position (organization_id, log_id, position)
  }

  aggregate Logs {
    root AppendLog
    child AppendElement
    partition_by organization_id
    conflict_key (organization_id, log_id)
  }

  command Append {
    input idempotency_key: string<128>
    input organization_id: uuid
    input log_id: uuid
    input element_id: uuid
    idempotency_key idempotency_key

    init_or_mutate AppendLog(organization_id, log_id) as log initialize {
      length: 0,
    }
    create AppendElement(organization_id, log_id, element_id) as element else ElementExists {
      element_id: element_id
    }
    set element.position = log.length + 1
    set log.length = log.length + 1

    return Appended { length: log.length }
  }
}
";
const READ_LOG: &str = "query ReadLog(
    $organization_id: AppendLog.organization_id,
    $log_id: AppendLog.log_id,
) {
    one log from AppendLog
        where organization_id == $organization_id && log_id == $log_id
        else Empty

    many tail from AppendElement
        where organization_id == $organization_id && log_id == $log_id
        order by position desc
        take 256

    return Found {
        log: log { length }
        tail: tail { element_id position }
    }
    outcomes Found | Empty
}
";
const READ_PAGE: &str = "query ReadPage(
    $organization_id: AppendElement.organization_id,
    $log_id: AppendElement.log_id,
    $after: Cursor?,
) {
    many elements from AppendElement
        where organization_id == $organization_id && log_id == $log_id
        order by position asc
        take 256 after $after

    return Found { elements: elements { element_id position } }
    outcomes Found
}
";
const ORGANIZATION: u8 = 0x51;
const DATABASE: &str = "default";
const KEYS: u8 = 3;
/// The log the probes append to; the checked workload never reads it.
const PROBE_LOG: u8 = 0xff;
const APPENDS_PER_PHASE: u16 = 12;
const READS_PER_PHASE: u16 = 18;
/// The window every read requests.
const WINDOW: u16 = 256;

fn key_name(log: u8) -> String {
    format!("log-{log:02x}")
}

fn element_id(writer: u8, index: u16) -> [u8; 16] {
    let mut bytes = [0xe0; 16];
    bytes[1] = writer;
    bytes[2..4].copy_from_slice(&index.to_be_bytes());
    bytes
}

fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

/// A fresh request identity per submission (retries reuse only the
/// idempotency key, never the request id).
fn fresh_request_id() -> Vec<u8> {
    static NEXT: AtomicU32 = AtomicU32::new(1);
    let n = NEXT.fetch_add(1, Ordering::Relaxed).to_be_bytes();
    riffdb_types::RequestId::from_unix_milliseconds_and_random(
        1000,
        [0x7a, 0x7a, 0x7a, 0x7a, 0x7a, 0x7a, n[0], n[1], n[2], n[3]],
    )
    .unwrap()
    .as_bytes()
    .to_vec()
}

/// The typed code of a client failure (SPEC 7.6).
fn error_code(error: &ClientError) -> &'static str {
    match error {
        ClientError::Application(error) => error.code().as_str(),
        ClientError::Public(error) => error
            .application_code_hint()
            .unwrap_or_else(|| ApplicationErrorCode::from_public_kind(error.kind()))
            .as_str(),
        // Both arise before any request byte is sent: TLS failures only while
        // configuring or connecting the channel, before the handshake
        // completes, and identity generation before submission.
        ClientError::Tls(_) | ClientError::IdentifierGeneration(_) => classify::NOT_SUBMITTED,
        // A connection failure is also how the client reports an
        // unclassified transport status after the request was sent, and the
        // others arrive after submission: the commit is unknown.
        ClientError::ConnectionFailure
        | ClientError::DetailsFree(_)
        | ClientError::Protocol(_)
        | ClientError::OutcomeUnknown(_) => ApplicationErrorCode::OutcomeUnknown.as_str(),
    }
}

async fn deploy(client: &mut RiffDbClient, admin: &CallMetadata) -> [u8; 32] {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(70),
                source: CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = deployed.result else {
        panic!("history contract not activated: {deployed:?}")
    };
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: request_id(71),
                contract: Some(app_v1::ContractSelector {
                    lineage: LINEAGE.into(),
                    version: 1,
                    bundle_hash: contract.bundle_hash,
                }),
                module_name: "logs".into(),
                module_version: 1,
                queries: vec![
                    app_v1::NamedQuerySource {
                        name: "ReadLog".into(),
                        source: READ_LOG.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "ReadPage".into(),
                        source: READ_PAGE.into(),
                    },
                ],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            admin,
        )
        .await
        .unwrap();
    assert_eq!(
        module.outcome,
        app_v1::QueryModuleDeploymentOutcome::Activated as i32,
        "{module:?}"
    );
    module.module.unwrap().module_hash.try_into().unwrap()
}

async fn authority(
    client: &mut RiffDbClient,
    admin: &CallMetadata,
    module: [u8; 32],
) -> CallMetadata {
    let bundle = riffdb_contract_compiler::compile_contract_source(CONTRACT).unwrap();
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    // Canonical order: commands, entities, queries, then the role identity.
    let mut permissions = vec![permission(
        v1::capability_permission::Permission::InvokeCommand(v1::LineageScopedStableId {
            contract_lineage: LINEAGE.into(),
            stable_id: bundle.commands()[0].command_id().get(),
        }),
    )];
    let mut field_visibility = Vec::new();
    for entity in bundle.schema().entities() {
        permissions.push(permission(
            v1::capability_permission::Permission::ReadEntity(v1::LineageScopedStableId {
                contract_lineage: LINEAGE.into(),
                stable_id: entity.id().get(),
            }),
        ));
        field_visibility.push(v1::EntityFieldVisibility {
            contract_lineage: LINEAGE.into(),
            entity_type_id: entity.id().get(),
            field_ids: entity
                .record()
                .fields()
                .iter()
                .map(|f| f.id().get())
                .collect(),
            secret_field_ids: vec![],
        });
    }
    for query in ["ReadLog", "ReadPage"] {
        permissions.push(permission(
            v1::capability_permission::Permission::ExecuteNamedQuery(v1::NamedQueryPermission {
                contract_lineage: LINEAGE.into(),
                query_module_hash: module.to_vec(),
                query_name: query.into(),
            }),
        ));
    }
    permissions.push(permission(
        v1::capability_permission::Permission::ApplicationRoleIdentity(vec![0x67; 32]),
    ));
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(72),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(72).as_bytes().to_vec(),
                principal_id: "history-worker".into(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec!["replication-process-test".into()],
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions,
                    field_visibility,
                    max_scan_rows: 1000,
                    ..Default::default()
                }),
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::create_capability_response::Result::Normal(normal)) = response.result else {
        panic!("normal capability")
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = normal.result else {
        panic!("created capability")
    };
    CallMetadata::authenticated(riffdb_client_rust::BearerCredential::new(&created.token).unwrap())
}

/// One append's submitted identity.
#[derive(Clone)]
struct Append {
    op: String,
    log: u8,
    element: [u8; 16],
    idempotency_key: String,
}

impl Append {
    fn input_digest(&self) -> String {
        sha256_hex(
            format!(
                "{}|{}|{}",
                self.log,
                hex(&self.element),
                self.idempotency_key
            )
            .as_bytes(),
        )
    }

    fn request(&self) -> v1::ExecuteCommandRequest {
        let mut fields = [
            (
                "element_id",
                v1::value::Kind::UuidValue(self.element.to_vec()),
            ),
            (
                "idempotency_key",
                v1::value::Kind::StringValue(self.idempotency_key.clone()),
            ),
            ("log_id", v1::value::Kind::UuidValue(vec![self.log; 16])),
            (
                "organization_id",
                v1::value::Kind::UuidValue(vec![ORGANIZATION; 16]),
            ),
        ]
        .into_iter()
        .map(|(name, kind)| v1::ValueField {
            name: name.into(),
            field_id: None,
            value: Some(v1::Value { kind: Some(kind) }),
        })
        .collect::<Vec<_>>();
        fields.sort_by(|left, right| left.name.cmp(&right.name));
        v1::ExecuteCommandRequest {
            request_id: fresh_request_id(),
            command_name: "Append".into(),
            expected_contract_version: Some(1),
            input: Some(v1::Value {
                kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
            }),
        }
    }
}

/// The digest of a stored outcome, whether returned or looked up.
fn outcome_digest(response: &v1::ExecuteCommandResponse) -> String {
    sha256_hex(format!("{}|{:?}", response.outcome_type, response.outcome).as_bytes())
}

fn appended_length(response: &v1::ExecuteCommandResponse) -> Option<u64> {
    let Some(v1::value::Kind::RecordValue(record)) = response.outcome.as_ref()?.kind.as_ref()
    else {
        return None;
    };
    record
        .fields
        .iter()
        .find(|f| f.name == "length")
        .and_then(|f| match f.value.as_ref()?.kind.as_ref()? {
            v1::value::Kind::U64Value(length) => Some(*length),
            _ => None,
        })
}

/// Submits one append attempt and records it at return.
async fn append(
    client: &mut RiffDbClient,
    caller: &CallMetadata,
    recorder: &Recorder,
    append: &Append,
    attempt: u8,
) -> Option<v1::ExecuteCommandResponse> {
    let invoke = monotonic_ns();
    let result = client.execute(append.request(), caller).await;
    let response = result.as_ref().ok().cloned();
    recorder
        .finish(|returned| {
            let mut write = Write {
                op: append.op.clone(),
                attempt,
                invoke_ns: invoke,
                return_ns: returned,
                node: "primary".into(),
                database: DATABASE.into(),
                key: key_name(append.log),
                element: hex(&append.element),
                idempotency_key: append.idempotency_key.clone(),
                input_digest: append.input_digest(),
                result: ResultClass::Ok,
                error: None,
                commit_sequence: None,
                incarnation: None,
                contract_version: None,
                replayed: false,
                outcome_digest: None,
                position: None,
            };
            match &result {
                Ok(response) => {
                    write.commit_sequence = Some(response.commit_sequence);
                    write.incarnation = Some(response.history_incarnation);
                    write.contract_version = Some(response.contract_version);
                    write.replayed = response.status
                        == v1::execute_command_response::CompletionStatus::Replayed as i32;
                    write.outcome_digest = Some(outcome_digest(response));
                    write.position = appended_length(response);
                }
                Err(error) => {
                    let code = error_code(error);
                    write.result = classify::class_of(code).unwrap_or(ResultClass::Unknown);
                    write.error = Some(code.into());
                }
            }
            Record::Write(write)
        })
        .unwrap();
    response
}

fn log_query(log: u8, options: QueryOptions, module: [u8; 32], name: &str) -> NamedQuery {
    NamedQuery::new(
        ApplicationContract::Active,
        name,
        Some(module),
        BTreeMap::from([
            (
                "organization_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([ORGANIZATION; 16])),
            ),
            (
                "log_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([log; 16])),
            ),
        ]),
        None,
    )
    .unwrap()
    // One submission: an SDK retry must not hide an attempt from the history.
    .with_options(options.with_maximum_attempts(AttemptBudget::new(1).unwrap()))
    .unwrap()
}

fn element_of(record: &riffdb_client_rust::ApplicationRecord) -> (u64, String) {
    let ApplicationValue::Uuid(element) = &record.fields["element_id"] else {
        panic!("element_id is a uuid: {record:?}")
    };
    let ApplicationValue::U64(position) = record.fields["position"] else {
        panic!("position is a u64: {record:?}")
    };
    (position, hex(element.as_bytes()))
}

fn read_shape(result: &NamedQueryResult) -> (u64, Vec<TailEntry>) {
    if result.outcome == "Empty" {
        return (0, Vec::new());
    }
    assert_eq!(result.outcome, "Found");
    let ApplicationValue::U64(length) = result.fields["log"].records[0].fields["length"] else {
        panic!("length is a u64")
    };
    let mut tail: Vec<TailEntry> = result.fields["tail"]
        .records
        .iter()
        .map(|record| {
            let (position, element) = element_of(record);
            TailEntry { position, element }
        })
        .collect();
    tail.reverse();
    (length, tail)
}

struct Reader<'a> {
    op: String,
    node: &'a str,
    client: &'a mut StableApplicationClient,
    policy: ReadPolicy,
    token: Option<u64>,
}

async fn read(
    reader: Reader<'_>,
    caller: &CallMetadata,
    recorder: &Recorder,
    module: [u8; 32],
    log: u8,
) {
    let options = match reader.policy {
        ReadPolicy::Primary => QueryOptions::new().at_least_admission_head(),
        ReadPolicy::Causal => QueryOptions::new().read_after_commit(reader.token.unwrap()),
        ReadPolicy::Available | ReadPolicy::Bounded => QueryOptions::new(),
    };
    let invoke = monotonic_ns();
    let result = reader
        .client
        .execute_named_query(log_query(log, options, module, "ReadLog"), caller)
        .await;
    recorder
        .finish(|returned| {
            let mut read = Read {
                op: reader.op.clone(),
                attempt: 0,
                invoke_ns: invoke,
                return_ns: returned,
                node: reader.node.into(),
                database: DATABASE.into(),
                key: key_name(log),
                policy: reader.policy,
                token_sequence: reader.token,
                result: ResultClass::Ok,
                error: None,
                snapshot: None,
                contract_version: None,
                length: None,
                window: WINDOW,
                tail: Vec::new(),
            };
            match &result {
                Ok(result) => {
                    let (length, tail) = read_shape(result);
                    read.snapshot = Some(result.application_head);
                    read.contract_version = Some(result.identity.contract_version);
                    read.length = Some(length);
                    read.tail = tail;
                }
                Err(error) => {
                    read.result = ResultClass::Failed;
                    read.error = Some(
                        error
                            .semantic_error()
                            .map_or(ApplicationErrorCode::OutcomeUnknown, |e| e.code())
                            .as_str()
                            .into(),
                    );
                }
            }
            Record::Read(read)
        })
        .unwrap();
}

struct Shared {
    module: [u8; 32],
    caller: CallMetadata,
    latest: AtomicU64,
}

async fn writer(
    fixture: &Fixture,
    shared: &Shared,
    recorder: &Recorder,
    writer: u8,
    phase: u16,
) -> Vec<(Append, v1::ExecuteCommandResponse)> {
    let mut client = fixture.client("primary").await;
    let mut acknowledged = Vec::new();
    for i in 0..APPENDS_PER_PHASE {
        let index = phase * APPENDS_PER_PHASE + i;
        let item = Append {
            op: format!("w{writer}-{index}"),
            log: u8::try_from(index % u16::from(KEYS)).unwrap(),
            element: element_id(writer, index),
            idempotency_key: format!("append-{writer}-{index}"),
        };
        let response = append(&mut client, &shared.caller, recorder, &item, 0)
            .await
            .expect("an append to a healthy primary is acknowledged");
        shared
            .latest
            .fetch_max(response.commit_sequence, Ordering::SeqCst);
        acknowledged.push((item, response));
    }
    acknowledged
}

async fn reader(fixture: &Fixture, shared: &Shared, recorder: &Recorder, phase: u16) {
    let mut primary = fixture.application_client().await;
    let mut follower = fixture.application_client_for("follower").await;
    for i in 0..READS_PER_PHASE {
        let log = u8::try_from(i % u16::from(KEYS)).unwrap();
        let op = format!("r{phase}-{i}");
        let token = shared.latest.load(Ordering::SeqCst);
        let reader = match i % 3 {
            0 => Reader {
                op,
                node: "primary",
                client: &mut primary,
                policy: ReadPolicy::Primary,
                token: None,
            },
            1 if token > 0 => Reader {
                op,
                node: "follower",
                client: &mut follower,
                policy: ReadPolicy::Causal,
                token: Some(token),
            },
            _ => Reader {
                op,
                node: "follower",
                client: &mut follower,
                policy: ReadPolicy::Available,
                token: None,
            },
        };
        read(reader, &shared.caller, recorder, shared.module, log).await;
    }
}

async fn probe(
    fixture: &Fixture,
    shared: &Shared,
    recorder: &Recorder,
    node: &str,
    index: u16,
) -> Option<u64> {
    let mut client = fixture.client(node).await;
    let item = Append {
        op: format!("probe-{node}"),
        log: PROBE_LOG,
        element: element_id(0xff, index),
        idempotency_key: format!("probe-{node}-{index}"),
    };
    let invoke = monotonic_ns();
    let result = client.execute(item.request(), &shared.caller).await;
    recorder
        .finish(|returned| {
            Record::Probe(Probe {
                round: 1,
                node: node.into(),
                database: DATABASE.into(),
                invoke_ns: invoke,
                return_ns: returned,
                accepted: result.is_ok(),
                incarnation: result.as_ref().ok().map(|r| r.history_incarnation),
                error: result.as_ref().err().map(|e| error_code(e).into()),
            })
        })
        .unwrap();
    result.ok().map(|r| r.commit_sequence)
}

/// Pages one node's whole log at a token; returns its applied head and
/// elements in position order.
async fn full_log(
    client: &mut StableApplicationClient,
    caller: &CallMetadata,
    module: [u8; 32],
    log: u8,
    token: u64,
) -> (u64, Vec<String>) {
    let mut elements = Vec::new();
    let mut cursor: Option<String> = None;
    let mut head = None;
    loop {
        let mut options = QueryOptions::new().read_after_commit(token);
        if let Some(cursor) = cursor.take() {
            options = options.after(cursor);
        }
        let page = client
            .execute_named_query(log_query(log, options, module, "ReadPage"), caller)
            .await
            .expect("a quiescent page read succeeds");
        assert!(
            head.is_none_or(|h| h == page.application_head),
            "one snapshot head"
        );
        head = Some(page.application_head);
        for record in &page.fields["elements"].records {
            let (position, element) = element_of(record);
            assert_eq!(position, elements.len() as u64 + 1, "pages are contiguous");
            elements.push(element);
        }
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    (head.unwrap_or(token), elements)
}

/// The applied application sequence at a store position.
fn applied_application(position: ChangelogHistoryPointV3) -> u64 {
    position
        .frontier()
        .application()
        .map_or(0, |sequence| sequence.get())
}

/// A digest of every replicated authoritative row of one captured store.
fn content_digest(model: &AuthoritativeNamespaceModel) -> String {
    let mut digest = Sha256::new();
    for (namespace, rows) in model.namespaces() {
        for (key, value) in rows {
            digest.update(namespace.tag().to_be_bytes());
            for part in [key, value] {
                digest.update((part.len() as u64).to_be_bytes());
                digest.update(part);
            }
        }
        digest.update(b"end");
        digest.update(namespace.tag().to_be_bytes());
    }
    hex(&digest.finalize())
}

/// Each stopped node's applied application sequence and content digest at
/// one store position: independent of the paged logs, which come through the
/// query path.
///
/// Stopping the follower cannot wait for the primary to go quiet: every
/// stream the follower opens, including the reopen that reports its
/// acknowledgement after a commit, appends audit receipts to the primary's
/// administration history, and every statistics read of the primary appends
/// more. So the follower's store can stop on an administration prefix of the
/// primary's. Content is compared at one position by applying to the
/// follower's captured rows only the primary's receipts after the follower's
/// exact pin, with predecessor-checked application, and comparing at the
/// primary's head. A follower pin off the primary's history, a receipt whose
/// prior state disagrees with the follower's rows, or different rows at the
/// head all leave the digests different. Application lag is not hidden: each
/// node records its own store's application sequence, which the oracle
/// requires to agree.
fn checkpoint_nodes(primary: &Path, follower: &Path) -> [(&'static str, u64, String); 2] {
    let applier = super::oracle::follower(follower);
    let mut cursor = applier.authoritative_state_v3().unwrap();
    let mut replica = AuthoritativeNamespaceModel::capture(cursor.as_mut()).unwrap();
    drop(cursor);
    applier.close().unwrap();
    let follower_applied = applied_application(replica.position());

    let ports = open_primary(primary);
    let source = ports.published_changelog_snapshot_v3().unwrap();
    let head =
        AuthoritativeNamespaceModel::capture(source.authoritative_state_v3().unwrap().as_mut())
            .unwrap();
    let mut replica_digest = content_digest(&replica);
    if replica.lineage() == head.lineage() {
        // A follower pin off the primary's history has no receipts after it.
        let mut receipts = source.changelog_receipts_v3(replica.lineage(), replica.position());
        // Bounded: the suffix is the follower's own stream audits.
        for _ in 0..4096 {
            let Ok(receipts) = receipts.as_mut() else {
                break;
            };
            match receipts.next_receipt() {
                Ok(Some(receipt)) => {
                    if replica.apply(&receipt).is_err() {
                        break;
                    }
                }
                Ok(None) => {
                    if replica.position() == head.position() {
                        replica_digest = content_digest(&replica);
                    }
                    break;
                }
                Err(_) => break,
            }
        }
    }
    let primary_applied = applied_application(head.position());
    let primary_digest = content_digest(&head);
    drop(source);
    drop(ports);
    [
        ("primary", primary_applied, primary_digest),
        ("follower", follower_applied, replica_digest),
    ]
}

/// Looks up every appended idempotency key's stored outcome on the primary
/// with the same-key lookup, and records each answer.
async fn lookups(fixture: &Fixture, shared: &Shared, recorder: &Recorder, keys: &[String]) {
    let mut client = fixture.client("primary").await;
    for key in keys {
        let invoke = monotonic_ns();
        let response = client
            .get_outcome(
                v1::GetOutcomeRequest {
                    request_id: fresh_request_id(),
                    contract_lineage: LINEAGE.into(),
                    command_name: "Append".into(),
                    idempotency_key: key.clone(),
                    outcome_uri: None,
                },
                &shared.caller,
            )
            .await
            .expect("a same-key lookup on the primary answers");
        recorder
            .finish(|returned| {
                let found = match &response.result {
                    Some(v1::get_outcome_response::Result::Found(found)) => Some(found),
                    _ => None,
                };
                Record::Lookup(Lookup {
                    node: "primary".into(),
                    database: DATABASE.into(),
                    idempotency_key: key.clone(),
                    invoke_ns: invoke,
                    return_ns: returned,
                    found: found.is_some(),
                    commit_sequence: found.map(|f| f.commit_sequence),
                    outcome_digest: found.map(outcome_digest),
                })
            })
            .unwrap();
    }
}

/// The final quiescent checkpoint: every log paged from both nodes at the
/// head, then both nodes stopped and each one's own state digested.
async fn checkpoint(
    fixture: &Fixture,
    shared: &Shared,
    recorder: &Recorder,
    head: u64,
    nodes: [&mut ChildProcessController; 2],
) {
    let started = monotonic_ns();
    let mut logs = Vec::new();
    for node in ["primary", "follower"] {
        let mut client = if node == "primary" {
            fixture.application_client().await
        } else {
            fixture.application_client_for("follower").await
        };
        for log in 0..KEYS {
            let (_, elements) =
                full_log(&mut client, &shared.caller, shared.module, log, head).await;
            logs.push((node, log, elements));
        }
    }
    let [primary, follower] = nodes;
    stop(follower);
    stop(primary);
    let nodes = checkpoint_nodes(&fixture.database("primary"), &fixture.database("follower"))
        .into_iter()
        .map(|(node, applied_sequence, content_digest)| CheckpointNode {
            node: node.into(),
            applied_sequence,
            content_digest,
            projections: Vec::new(),
        })
        .collect();
    recorder
        .finish(|reached| {
            Record::Checkpoint(Checkpoint {
                id: "final".into(),
                database: DATABASE.into(),
                started_ns: started,
                reached_ns: reached,
                bound_ns: 60_000_000_000,
                final_checkpoint: true,
                nodes,
            })
        })
        .unwrap();
    for (node, log, elements) in logs {
        recorder
            .record(&Record::Log(LogChunk {
                checkpoint: "final".into(),
                node: node.into(),
                database: DATABASE.into(),
                key: key_name(log),
                offset: 0,
                length: elements.len() as u64,
                elements,
            }))
            .unwrap();
    }
}

/// An edit of every recorded file's records, in file order.
type Planting = Box<dyn Fn(&mut Vec<Vec<Record>>)>;

/// Rewrites a recorded history with one planted defect.
fn plant(files: &[PathBuf], dir: &Path, change: Planting) -> Vec<PathBuf> {
    let mut histories: Vec<Vec<Record>> = files
        .iter()
        .map(|file| {
            std::fs::read_to_string(file)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect()
        })
        .collect();
    change(&mut histories);
    std::fs::create_dir(dir).unwrap();
    histories
        .iter()
        .zip(files)
        .map(|(records, file)| {
            let path = dir.join(file.file_name().unwrap());
            let mut out = std::fs::File::create(&path).unwrap();
            for record in records {
                serde_json::to_writer(&mut out, record).unwrap();
                out.write_all(b"\n").unwrap();
            }
            path
        })
        .collect()
}

fn check(files: &[PathBuf], scratch: &Path) -> (Report, Report) {
    std::fs::create_dir_all(scratch).unwrap();
    // The run manifest binds the database to profile B; the history's own
    // declaration is only a cross-check.
    let config = Config::default().with_profile(DATABASE, Profile::B);
    (
        check_complete(files, scratch, &config).unwrap(),
        check_continuous(files, scratch, &config).unwrap(),
    )
}

fn header_of(records: &[Record]) -> &Header {
    let Some(Record::Header(header)) = records.first() else {
        panic!("a history file starts with its header")
    };
    assert_eq!(header.schema, HISTORY_SCHEMA);
    assert_eq!(header.clock, HISTORY_CLOCK);
    header
}

// req: END-021
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_oracle_accepts_a_clean_two_node_history() {
    let fixture = Fixture::new();
    let mut initial = fixture.start("primary", None);
    stop(&mut initial);
    let (lineage, admin, _) = seed_primary(&fixture.database("primary"));
    let mut primary = fixture.start("primary", None);
    let mut client = fixture.client("primary").await;
    let replication = create_replication_capability(&mut client, &admin).await;
    let module = deploy(&mut client, &admin).await;
    let caller = authority(&mut client, &admin, module).await;
    fixture.configure_follower(lineage, &replication);
    let mut follower = fixture.start("follower", Some("follower"));

    let histories = ScratchDir::new("history-two-node").unwrap();
    let path = |name: &str| histories.join(format!("{name}.history.jsonl"));
    let writer_a = Recorder::create(&path("writer-a"), "writer-a", Language::Rust).unwrap();
    let writer_b = Recorder::create(&path("writer-b"), "writer-b", Language::Rust).unwrap();
    let reads = Recorder::create(&path("reader"), "reader", Language::Rust).unwrap();
    let orchestrator =
        Recorder::create(&path("orchestrator"), "orchestrator", Language::Rust).unwrap();
    // A primary and one follower under local acknowledgement: profile B.
    orchestrator
        .record(&Record::Profile(DatabaseProfile {
            database: DATABASE.into(),
            profile: Profile::B,
        }))
        .unwrap();
    let shared = Shared {
        module,
        caller,
        latest: AtomicU64::new(0),
    };

    let (first, first_b, _) = tokio::join!(
        writer(&fixture, &shared, &writer_a, 1, 0),
        writer(&fixture, &shared, &writer_b, 2, 0),
        reader(&fixture, &shared, &reads, 0),
    );

    // Fault: the follower restarts (not the primary restart the 120 s
    // ceiling gates). Meanwhile an acknowledged append is retried with its
    // idempotency key, and the key is reused with another input, which must
    // be refused.
    let injected = monotonic_ns();
    stop(&mut follower);
    orchestrator
        .record(&Record::Fault(Fault {
            id: "follower-restart".into(),
            class: FaultClass::Other,
            injected_ns: injected,
        }))
        .unwrap();
    let (original, acknowledged) = first.last().cloned().unwrap();
    let replay = append(&mut client, &shared.caller, &writer_a, &original, 1)
        .await
        .expect("the retry replays the stored outcome");
    assert_eq!(
        replay.status,
        v1::execute_command_response::CompletionStatus::Replayed as i32
    );
    assert_eq!(replay.commit_sequence, acknowledged.commit_sequence);
    let reuse = Append {
        op: "reuse".into(),
        element: element_id(9, 0),
        ..original.clone()
    };
    assert!(
        append(&mut client, &shared.caller, &writer_a, &reuse, 0)
            .await
            .is_none(),
        "a reused idempotency key with another input is refused"
    );
    follower = fixture.start("follower", Some("follower"));
    orchestrator
        .finish(|recovered| {
            Record::Recovered(Recovered {
                id: "follower-restart".into(),
                recovered_ns: recovered,
            })
        })
        .unwrap();

    let (second, second_b, _) = tokio::join!(
        writer(&fixture, &shared, &writer_a, 1, 1),
        writer(&fixture, &shared, &writer_b, 2, 1),
        reader(&fixture, &shared, &reads, 1),
    );

    // Every key's same-key lookup, before the probe commit, so the follower
    // applying the probe has applied everything the lookups recorded.
    let keys: Vec<String> = [&first, &first_b, &second, &second_b]
        .into_iter()
        .flatten()
        .map(|(append, _)| append.idempotency_key.clone())
        .collect();
    lookups(&fixture, &shared, &orchestrator, &keys).await;

    // One probe round: exactly one node accepts.
    let accepted = probe(&fixture, &shared, &orchestrator, "primary", 1).await;
    let head = accepted.expect("the primary accepts its probe");
    assert!(
        probe(&fixture, &shared, &orchestrator, "follower", 2)
            .await
            .is_none(),
        "the follower refuses its probe"
    );
    checkpoint(
        &fixture,
        &shared,
        &orchestrator,
        head,
        [&mut primary, &mut follower],
    )
    .await;
    for recorder in [&writer_a, &writer_b, &reads, &orchestrator] {
        recorder.flush().unwrap();
    }

    let files: Vec<PathBuf> = ["writer-a", "writer-b", "reader", "orchestrator"]
        .into_iter()
        .map(path)
        .collect();
    let (complete, continuous) = check(&files, &histories.join("scratch-clean"));
    assert!(
        complete.passed(),
        "the clean two-node history fails: {complete:#?}"
    );
    assert!(
        continuous.passed(),
        "the clean two-node history fails: {continuous:#?}"
    );
    assert_eq!(
        complete.totals.write_attempts,
        u64::from(4 * APPENDS_PER_PHASE) + 2
    );
    assert_eq!(complete.totals.retries, 1);
    assert_eq!(complete.totals.probes, 2);

    // The same history with each negative control planted fails with it.
    let refused = hex(&element_id(9, 0));
    let controls: [(&str, V, bool, Planting); 6] = [
        (
            "diverged",
            V::ReplicaDigestsDiffer,
            true,
            Box::new(|h| {
                for record in &mut h[3] {
                    if let Record::Checkpoint(c) = record {
                        c.nodes[1].content_digest = sha256_hex(b"another state");
                    }
                }
            }),
        ),
        (
            "looked-up",
            V::OutcomeLookupDisagrees,
            true,
            Box::new(|h| {
                let lookup = h[3]
                    .iter_mut()
                    .find_map(|record| match record {
                        Record::Lookup(lookup) => Some(lookup),
                        _ => None,
                    })
                    .expect("a recorded lookup");
                lookup.outcome_digest = Some(sha256_hex(b"another outcome"));
            }),
        ),
        (
            "lost",
            V::LostAcknowledgedWrite,
            false,
            Box::new(|h| {
                for record in &mut h[3] {
                    if let Record::Log(log) = record
                        && log.key == key_name(0)
                    {
                        log.elements.pop();
                        log.length -= 1;
                    }
                }
            }),
        ),
        (
            "stale",
            V::StaleRead,
            true,
            Box::new(|h| {
                let read = h[2]
                    .iter_mut()
                    .rev()
                    .find_map(|record| match record {
                        Record::Read(read)
                            if read.policy == ReadPolicy::Primary
                                && read.length.is_some_and(|l| l > 0) =>
                        {
                            Some(read)
                        }
                        _ => None,
                    })
                    .expect("a primary read of a written log");
                read.length = Some(0);
                read.tail.clear();
            }),
        ),
        (
            "dirty",
            V::FailedWriteVisible,
            true,
            Box::new(move |h| {
                let read = h[2]
                    .iter_mut()
                    .rev()
                    .find_map(|record| match record {
                        Record::Read(read) if read.node == "follower" && !read.tail.is_empty() => {
                            Some(read)
                        }
                        _ => None,
                    })
                    .expect("a follower read of a written log");
                read.tail.last_mut().unwrap().element = refused.clone();
            }),
        ),
        (
            "duplicate",
            V::DuplicateEffect,
            false,
            Box::new(|h| {
                for record in &mut h[3] {
                    if let Record::Log(log) = record
                        && log.key == key_name(1)
                    {
                        let first = log.elements[0].clone();
                        log.elements.push(first);
                        log.length += 1;
                    }
                }
            }),
        ),
    ];
    for (name, class, windowed, change) in controls {
        let planted = plant(&files, &histories.join(name), change);
        for file in &planted {
            let records: Vec<Record> = std::fs::read_to_string(file)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            header_of(&records);
        }
        let (complete, continuous) = check(&planted, &histories.join(format!("scratch-{name}")));
        assert!(complete.has(class), "{name}: {:?}", complete.counts);
        assert!(
            !complete.counterexample.is_empty(),
            "{name}: quotes its records"
        );
        if windowed {
            assert!(
                continuous.has(class),
                "{name} (continuous): {:?}",
                continuous.counts
            );
        }
    }
}
