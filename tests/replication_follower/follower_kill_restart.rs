//! A follower SIGKILLed alone while its primary keeps writing restarts, catches
//! up and serves a causal read. Its store carries the source's validated-prefix
//! checkpoint, and the writes after it leave event and outbox-status rows in
//! the suffix that the follower's complete startup validation walks.
// req: REP-002, REP-004, REC-001
use super::support::*;
use redb::ReadableTable as _;
use riffdb_client_rust::{
    ApplicationContract, ApplicationUuid, ApplicationValue, AttemptBudget, BearerCredential,
    CallMetadata, NamedQuery, QueryOptions, RiffDbClient, app_v1, v1,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;

const LINEAGE: &str = "FollowerKill";
const CONTRACT: &str = "contract FollowerKill version 1 {
  entity Note {
    key (organization_id: uuid, note_id: uuid)
    field title: string<64>
  }

  aggregate Notes {
    root Note
    partition_by organization_id
    conflict_key (organization_id, note_id)
  }

  event NoteCreated {
    partition_by (organization_id)
    organization_id: uuid
    note_id: uuid
    title: string<64>
  }

  command CreateNote {
    input idempotency_key: string<128>
    input organization_id: uuid
    input note_id: uuid
    input title: string<64>

    idempotency_key idempotency_key
    create Note(organization_id, note_id) as note
      else NoteExists { note_id: note_id }
    set note.title = title
    emit NoteCreated {
      organization_id: organization_id,
      note_id: note_id,
      title: title
    }
    return Created { note: note }
  }
}
";
const QUERY_NAME: &str = "NoteTitle";
const QUERY: &str = "query NoteTitle(
    $organization_id: Note.organization_id,
    $note_id: Note.note_id,
) {
    one note from Note
        where organization_id == $organization_id && note_id == $note_id
        else NotFound

    return Found { note: note { note_id title } }
}
";
const ORGANIZATION: u8 = 0x47;
/// The first note's id, clear of the fixture's request ids.
const FIRST: u32 = 0x40;
/// Minimum writes committed; the writer keeps committing until after the
/// follower restarts so optimized builds never finish the batch early.
const MIN_WRITES: u32 = 96;
const MAX_WRITES: u32 = 4096;
/// Writes the follower applies before it is killed, and the writes the
/// primary makes durable while it is down.
const BEFORE_KILL: u64 = 12;
const WHILE_DOWN: u64 = 12;

async fn deploy(client: &mut RiffDbClient, admin: &CallMetadata) -> [u8; 32] {
    let deployed = client
        .deploy_contract(
            v1::DeployContractRequest {
                request_id: request_id(0xa0),
                source: CONTRACT.into(),
                ..Default::default()
            },
            admin,
        )
        .await
        .unwrap();
    let Some(v1::deploy_contract_response::Result::Activated(contract)) = deployed.result else {
        panic!("contract not activated: {deployed:?}")
    };
    let module = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: request_id(0xa1),
                contract: Some(app_v1::ContractSelector {
                    lineage: LINEAGE.into(),
                    version: 1,
                    bundle_hash: contract.bundle_hash,
                }),
                module_name: "notes".into(),
                module_version: 1,
                queries: vec![app_v1::NamedQuerySource {
                    name: QUERY_NAME.into(),
                    source: QUERY.into(),
                }],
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
    let entity = &bundle.schema().entities()[0];
    let permission = |permission| v1::CapabilityPermission {
        permission: Some(permission),
    };
    let response = client
        .create_capability(
            v1::CreateCapabilityRequest {
                rotates_capability_id: None,
                request_id: request_id(0xa2),
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id(0xa2).as_bytes().to_vec(),
                principal_id: "follower-kill-writer".into(),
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
                    permissions: vec![
                        permission(v1::capability_permission::Permission::InvokeCommand(
                            v1::LineageScopedStableId {
                                contract_lineage: LINEAGE.into(),
                                stable_id: bundle.commands()[0].command_id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ReadEntity(
                            v1::LineageScopedStableId {
                                contract_lineage: LINEAGE.into(),
                                stable_id: entity.id().get(),
                            },
                        )),
                        permission(v1::capability_permission::Permission::ExecuteNamedQuery(
                            v1::NamedQueryPermission {
                                contract_lineage: LINEAGE.into(),
                                query_module_hash: module.to_vec(),
                                query_name: QUERY_NAME.into(),
                            },
                        )),
                        permission(
                            v1::capability_permission::Permission::ApplicationRoleIdentity(
                                vec![0x68; 32],
                            ),
                        ),
                    ],
                    field_visibility: vec![v1::EntityFieldVisibility {
                        contract_lineage: LINEAGE.into(),
                        entity_type_id: entity.id().get(),
                        field_ids: entity
                            .record()
                            .fields()
                            .iter()
                            .map(|f| f.id().get())
                            .collect(),
                        secret_field_ids: vec![],
                    }],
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
    CallMetadata::authenticated(BearerCredential::new(&created.token).unwrap())
}

fn note_uuid(id: u32) -> [u8; 16] {
    let mut bytes = [0x40_u8; 16];
    bytes[12..16].copy_from_slice(&id.to_be_bytes());
    bytes
}

fn note_request_id(id: u32) -> Vec<u8> {
    let mut random = [0x50_u8; 10];
    random[6..10].copy_from_slice(&id.to_be_bytes());
    riffdb_types::RequestId::from_unix_milliseconds_and_random(1000, random)
        .unwrap()
        .as_bytes()
        .to_vec()
}

fn create_note(id: u32) -> v1::ExecuteCommandRequest {
    let mut fields = [
        (
            "idempotency_key",
            v1::value::Kind::StringValue(format!("note-{id}")),
        ),
        (
            "organization_id",
            v1::value::Kind::UuidValue(vec![ORGANIZATION; 16]),
        ),
        (
            "note_id",
            v1::value::Kind::UuidValue(note_uuid(id).to_vec()),
        ),
        ("title", v1::value::Kind::StringValue(format!("note {id}"))),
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
        request_id: note_request_id(id),
        command_name: "CreateNote".into(),
        expected_contract_version: Some(1),
        input: Some(v1::Value {
            kind: Some(v1::value::Kind::RecordValue(v1::ValueRecord { fields })),
        }),
    }
}

fn title_query(module: [u8; 32], note: u32, head: u64) -> NamedQuery {
    NamedQuery::new(
        ApplicationContract::Active,
        QUERY_NAME,
        Some(module),
        BTreeMap::from([
            (
                "organization_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes([ORGANIZATION; 16])),
            ),
            (
                "note_id".into(),
                ApplicationValue::Uuid(ApplicationUuid::from_bytes(note_uuid(note))),
            ),
        ]),
        None,
    )
    .unwrap()
    .with_options(
        QueryOptions::new()
            .read_after_commit(head)
            .with_maximum_attempts(AttemptBudget::new(1).unwrap()),
    )
    .unwrap()
}

/// Delivers the primary's events to a local archive, as the campaign's
/// primary does: each delivery leaves an outbox-status row that replicates.
fn configure_durable_local_outbox(fixture: &Fixture) {
    use std::io::Write as _;
    use std::os::unix::fs::PermissionsExt as _;
    let archive = fixture.root().join("primary-outbox");
    std::fs::create_dir(&archive).unwrap();
    std::fs::set_permissions(&archive, std::fs::Permissions::from_mode(0o700)).unwrap();
    let mut config = std::fs::OpenOptions::new()
        .append(true)
        .open(fixture.config("primary"))
        .unwrap();
    write!(
        config,
        "[maintenance.outbox]\nkind = \"durable_local\"\ndirectory = {:?}\n\
         quota_encoded_bytes = 1073741824\n",
        archive
    )
    .unwrap();
}

/// The killed follower's store, as an engine repair of a copy reads it: it
/// carries the source's replicated validated-prefix checkpoint and delivered
/// outbox-status rows, which its restart's complete validation walks.
fn assert_killed_store_premise(store: &std::path::Path) {
    use redb::{ReadableDatabase as _, ReadableTableMetadata as _, TableDefinition};
    let copy = tempfile::tempdir().unwrap();
    let repaired = copy.path().join("repaired.redb");
    std::fs::copy(store, &repaired).unwrap();
    let engine = redb::Database::open(&repaired).unwrap();
    let read = engine.begin_read().unwrap();
    let meta = read
        .open_table(TableDefinition::<&str, &[u8]>::new("meta"))
        .unwrap();
    assert!(
        meta.get("validated_prefix_checkpoint/v1")
            .unwrap()
            .is_some(),
        "the follower must hold its source's validated-prefix checkpoint"
    );
    let delivered = read
        .open_table(TableDefinition::<&[u8], &[u8]>::new("outbox_status"))
        .unwrap()
        .len()
        .unwrap();
    assert!(
        delivered > 0,
        "the follower must hold delivered outbox-status rows"
    );
}

/// The writes' commit sequences in order, published as each commits.
async fn wait_for_writes(progress: &mut watch::Receiver<Vec<u64>>, count: usize) -> u64 {
    let commits = progress
        .wait_for(|commits| commits.len() >= count)
        .await
        .expect("the writer stopped early");
    commits[count - 1]
}

// The endurance campaign's fault: the follower alone is SIGKILLed mid-stream
// while the primary keeps committing, and restarted while it still commits.
// Before the fix the restart was refused with `replication_source`: the
// follower's complete startup validation walked the event and outbox-status
// rows above the replicated validated-prefix checkpoint without counting
// them, then refused the open as a prefix count divergence.
// req: REP-002, REP-004, REC-001
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_follower_killed_alone_under_load_restarts_catches_up_and_serves_a_causal_read() {
    let fixture = Fixture::new();
    configure_durable_local_outbox(&fixture);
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

    // The primary commits continuously in its own task until after the follower
    // has been killed, restarted, and resumed; at least MIN_WRITES are written.
    let (published, mut progress) = watch::channel(Vec::new());
    let keep_writing = Arc::new(AtomicBool::new(true));
    let writer_keep = Arc::clone(&keep_writing);
    let writer = tokio::spawn(async move {
        let mut written = 0_u32;
        while written < MAX_WRITES && (written < MIN_WRITES || writer_keep.load(Ordering::Acquire))
        {
            let id = FIRST + written;
            let response = client.execute(create_note(id), &caller).await.unwrap();
            assert_eq!(response.outcome_type, "Created");
            published.send_modify(|commits| commits.push(response.commit_sequence));
            written += 1;
        }
        (caller, written)
    });

    // The follower applies part of the stream, then is killed mid-stream.
    let applied = wait_for_writes(&mut progress, BEFORE_KILL as usize).await;
    super::wait_for_commit(&fixture, &admin, applied).await;
    let killed = follower.kill(Duration::from_secs(30)).unwrap();
    assert!(!killed.status.success(), "the follower must die by SIGKILL");
    let killed_at = progress.borrow().len();
    assert!(
        !writer.is_finished(),
        "the primary must still be writing when the follower is killed"
    );
    assert_killed_store_premise(&fixture.database("follower"));

    // The primary commits more while the follower is down, and is still
    // committing when it restarts.
    wait_for_writes(&mut progress, killed_at + WHILE_DOWN as usize).await;
    let mut follower = fixture.spawn("follower", Some("follower"));
    if follower
        .wait_for_readiness("riffdbd-ready-v1\t", STARTUP_TIMEOUT)
        .is_err()
    {
        // The refusal is deterministic: a second start shows its cause.
        let stderr =
            super::refused_start::refused_stderr_in_mode(&fixture, "follower", Some("follower"));
        let cause = stderr.lines().filter(|line| line.contains("RDB-LOG-0004"));
        panic!(
            "the killed follower's restart was refused: {}",
            cause.collect::<Vec<_>>().join("\n")
        );
    }
    assert!(
        !writer.is_finished(),
        "the primary must still be writing when the follower restarts"
    );
    keep_writing.store(false, Ordering::Release);

    let (caller, total_written) = writer.await.unwrap();
    assert!(total_written >= MIN_WRITES);
    let last_id = FIRST + total_written - 1;
    let last = *progress.borrow().last().unwrap();
    super::wait_for_commit(&fixture, &admin, last).await;
    let result = fixture
        .application_client_for("follower")
        .await
        .execute_named_query(title_query(module, last_id, last), &caller)
        .await
        .expect("the restarted follower serves a causal read of the last write");
    assert_eq!(result.outcome, "Found");
    assert!(result.application_head >= last);
    assert_eq!(
        result.fields["note"].records[0].fields["title"],
        ApplicationValue::String(format!("note {last_id}"))
    );

    stop(&mut follower);
    stop(&mut primary);
}
