//! `OBL-0428-6`: only authoritative storage corruption fails readiness, with a
//! typed corruption cause; an invalid continuation answers `InvalidArgument`
//! and every other `ADR-0428` decision 5 class leaves health `Ready`.

use redb::{ReadableTable, TableDefinition};
use riffdb_errors::{ApplicationErrorCode, PublicErrorKind};
use riffdb_types::{EntityKeyBuilder, EntityTypeId};

use super::row_policy_defects::{
    HealthSnapshot, application_refusal, client_refusal, daemon_stderr_tail, health, send_control,
};
use super::*;

pub(super) const STORAGE_CORRUPTION_FIXTURE: &str = "storage-corruption-readiness";

const CALLER_D: &str = "018f0000-0000-7000-8000-000000000503";
const CASE_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const CORRUPT_ORG: u16 = 290;
const HEALTHY_ITEM_ORG: u16 = 291;
const HEALTHY_EVENT_ORG: u16 = 292;
const ABSENT_ANCHOR_ORG: u16 = 293;
const CONSUMER_STALL_ORG: u16 = 294;
const PROJECTION_CORRUPT_ORG: u16 = 295;
const PROJECTION_SETTLE: Duration = Duration::from_secs(20);

const ENTITIES_RAW: TableDefinition<&[u8], &[u8]> = TableDefinition::new("entities");

fn item_entity_schema(h: &Harness) -> TestResult<(EntityTypeId, Vec<u32>)> {
    let entity = h
        .bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "Item")
        .ok_or("Item entity missing from fixture bundle")?;
    let mut field_ids: Vec<u32> = entity
        .record()
        .fields()
        .iter()
        .map(|field| field.id())
        .filter(|id| entity.primary_key_fields().binary_search(id).is_err())
        .map(riffdb_types::FieldId::get)
        .collect();
    field_ids.sort_unstable();
    Ok((entity.id(), field_ids))
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn item_entity_key(entity_type: EntityTypeId, org_tag: u16, row_id: u64) -> TestResult<Vec<u8>> {
    let mut builder = EntityKeyBuilder::new(entity_type);
    builder.push_uuid(&org_uuid_bytes(org_tag))?;
    builder.push_u64(row_id)?;
    Ok(builder.finish()?.into_bytes())
}

async fn issue_admin_entity_reader(h: &mut Harness, nonce: u8) -> TestResult<CallMetadata> {
    use v1::capability_permission::Permission;
    let (entity_id, field_ids) = item_entity_schema(h)?;
    let lineage = h.bundle.lineage().as_str().to_owned();
    let perms = canonicalize_capability_permissions(vec![
        v1::CapabilityPermission {
            permission: Some(Permission::ReadEntity(v1::LineageScopedStableId {
                contract_lineage: lineage.clone(),
                stable_id: entity_id.get(),
            })),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::ScanCommits(v1::Unit {})),
        },
        v1::CapabilityPermission {
            permission: Some(Permission::ReadHealth(v1::Unit {})),
        },
    ])
    .map_err(|error| format!("canonicalize admin entity reader permissions: {error:?}"))?;

    let field_visibility = vec![v1::EntityFieldVisibility {
        contract_lineage: lineage,
        entity_type_id: entity_id.get(),
        field_ids,
        secret_field_ids: Vec::new(),
    }];

    let mut capability_id = [0u8; 16];
    capability_id[0] = 0x01;
    capability_id[1] = 0x8f;
    capability_id[6] = 0x70;
    capability_id[8] = 0x80;
    capability_id[14] = 0x60;
    capability_id[15] = nonce;

    let response = h
        .client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: capability_id.to_vec(),
                principal_id: format!("storage-corruption-admin-{nonce}"),
                actor_kind: v1::ActorKind::Human as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                rotates_capability_id: None,
                grant: Some(v1::CapabilityGrant {
                    tenant_scope: Some(v1::TenantScope {
                        scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
                    }),
                    partition_scope: Some(v1::PartitionScope {
                        scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
                    }),
                    permissions: perms,
                    field_visibility,
                    max_scan_rows: 1_000,
                    ..Default::default()
                }),
            },
            &h.admin,
        )
        .await
        .map_err(|error| format!("create admin entity reader capability: {error:?}"))?;
    let Some(v1::create_capability_response::Result::Normal(v1::NormalCreateCapabilityResult {
        result: Some(v1::normal_create_capability_result::Result::Created(created)),
    })) = response.result
    else {
        return Err(format!("admin entity reader capability not created: {response:?}").into());
    };
    Ok(CallMetadata::authenticated(BearerCredential::new(
        &created.token,
    )?))
}

/// Flips the last byte of every stored row in the `entities` table of a
/// stopped database file. Returns the number of damaged rows.
fn corrupt_entities_on_disk(database_path: &Path) -> TestResult<usize> {
    let raw = redb::Database::open(database_path)
        .map_err(|error| format!("open redb database for corruption: {error}"))?;
    let write = raw
        .begin_write()
        .map_err(|error| format!("begin redb corruption write: {error}"))?;
    let damaged = {
        let mut table = write
            .open_table(ENTITIES_RAW)
            .map_err(|error| format!("open entities table: {error}"))?;
        let mut rows = Vec::new();
        for entry in table
            .iter()
            .map_err(|error| format!("iterate entities table: {error}"))?
        {
            let (key, value) = entry.map_err(|error| format!("read entity row: {error}"))?;
            let mut bytes = value.value().to_vec();
            if bytes.is_empty() {
                continue;
            }
            let last = bytes.len() - 1;
            bytes[last] = bytes[last].wrapping_add(1);
            rows.push((key.value().to_vec(), bytes));
        }
        for (key, bytes) in &rows {
            table
                .insert(key.as_slice(), bytes.as_slice())
                .map_err(|error| format!("write corrupted entity row: {error}"))?;
        }
        rows.len()
    };
    write
        .commit()
        .map_err(|error| format!("commit corrupted entity rows: {error}"))?;
    Ok(damaged)
}

/// Corrupts regular non-empty files under `projections_root` (derived
/// projection state) after a clean stop. Returns the number of corrupted files.
fn corrupt_derived_projection_on_disk(projections_root: &Path) -> TestResult<usize> {
    let mut stack = vec![projections_root.to_path_buf()];
    let mut corrupted = 0_usize;
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.is_file() {
                let mut bytes = fs::read(&path)?;
                if bytes.is_empty() {
                    continue;
                }
                for byte in bytes.iter_mut().take(64) {
                    *byte ^= 0xA5;
                }
                fs::write(&path, bytes)?;
                corrupted += 1;
            }
        }
    }
    Ok(corrupted)
}

fn is_invalid_argument_client(error: &ClientError) -> bool {
    match error {
        ClientError::Public(public) => public.kind() == PublicErrorKind::Validation,
        ClientError::Application(app) => matches!(
            app.code(),
            ApplicationErrorCode::InvalidRequest
                | ApplicationErrorCode::InputInvalid
                | ApplicationErrorCode::CursorInvalid
        ),
        other => {
            let text = other.to_string();
            text.contains("InvalidArgument") || text.contains("invalid argument")
        }
    }
}

fn is_invalid_argument_app(error: &ApplicationClientError) -> bool {
    match error {
        ApplicationClientError::Client(error) => is_invalid_argument_client(error),
        _ => false,
    }
}

fn is_storage_unavailable_client(error: &ClientError) -> bool {
    match error {
        ClientError::Public(public) => public.kind() == PublicErrorKind::StorageUnavailable,
        ClientError::Application(app) => app.code() == ApplicationErrorCode::StorageUnavailable,
        _ => false,
    }
}

fn is_storage_unavailable_app(error: &ApplicationClientError) -> bool {
    match error {
        ApplicationClientError::Client(error) => is_storage_unavailable_client(error),
        _ => false,
    }
}

/// Inspects `daemon.stderr` for `AuthoritativeReadinessFailed` and `RDB-LOG-0005`
/// carrying a typed `StorageCorruption` cause rather than an untyped `"Integrity"`.
fn inspect_typed_corruption_readiness_failure(h: &Harness) -> Result<String, String> {
    let log = fs::read_to_string(h.temp.path.join("daemon.stderr")).unwrap_or_default();
    let has_readiness_telemetry = log.contains("\"kind\":\"AuthoritativeReadinessFailed\"");
    let stop_line = log
        .lines()
        .find(|line| line.contains("\"event_code\":\"RDB-LOG-0005\""));
    let cause = stop_line.and_then(|line| {
        let marker = "\"cause\":\"";
        let start = line.find(marker)? + marker.len();
        let rest = &line[start..];
        let end = rest.find('"')?;
        Some(rest[..end].to_owned())
    });
    if !has_readiness_telemetry {
        return Err(format!(
            "daemon.stderr has no AuthoritativeReadinessFailed telemetry (tail: {})",
            daemon_stderr_tail(h)
        ));
    }
    match cause.as_deref() {
        None => Err(format!(
            "daemon.stderr has no RDB-LOG-0005 runtime stop cause (tail: {})",
            daemon_stderr_tail(h)
        )),
        Some("Integrity") => Err(
            "readiness failed with untyped bare `Integrity` instead of a typed StorageCorruption cause"
                .to_owned(),
        ),
        Some(typed_cause)
            if typed_cause.contains("Corruption")
                || typed_cause.contains("Corrupt")
                || typed_cause.contains("StorageCorruption")
                || typed_cause.starts_with("Integrity(") =>
        {
            Ok(typed_cause.to_owned())
        }
        Some(other) => Err(format!(
            "RDB-LOG-0005 recorded unexpected non-corruption cause `{other}`"
        )),
    }
}

async fn assert_readiness_failed_with_typed_corruption(
    h: &mut Harness,
    label: &str,
    failures: &mut Vec<String>,
) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let health_outcome = loop {
        match health(h).await {
            Ok(snapshot) if snapshot.status != v1::HealthStatus::NotReady as i32 => {
                if tokio::time::Instant::now() >= deadline {
                    break format!("health did not fail readiness: {snapshot}");
                }
                tokio::task::yield_now().await;
            }
            Ok(snapshot) => {
                break format!("health dropped to NotReady: {snapshot}");
            }
            Err(error) => {
                break format!("health failed as runtime stopped ({error})");
            }
        }
    };
    if health_outcome.starts_with("health did not fail readiness") {
        failures.push(format!("{label}: {health_outcome}"));
        return health_outcome;
    }
    // Wait for the stopped daemon to finish flushing `RDB-LOG-0005` to stderr.
    let _ = h.stop_daemon().await;
    match inspect_typed_corruption_readiness_failure(h) {
        Ok(cause) => format!("{health_outcome}; typed cause: {cause}"),
        Err(error) => {
            failures.push(format!("{label}: {error}"));
            format!("{health_outcome}; {error}")
        }
    }
}

async fn run_corrupted_entity_query_case(
    arm_policy_defect_too: bool,
    failures: &mut Vec<String>,
) -> TestResult<String> {
    let label = if arm_policy_defect_too {
        "corrupted entity on disk + armed policy defect (corruption precedence)"
    } else {
        "corrupted entity on disk via ExecuteQuery"
    };
    let mut h =
        Harness::boot_with_rpc_timeout(STORAGE_CORRUPTION_FIXTURE, CASE_RPC_TIMEOUT).await?;
    let caller = h.issue_capability(CALLER_D, 0x41, true, 1_000).await?;
    let head = h
        .seed_items_range(
            &caller,
            "corrupt-seed",
            CORRUPT_ORG,
            CALLER_D,
            1,
            1,
            "visible",
            "corrupt",
            10,
        )
        .await?;
    let baseline = health(&mut h)
        .await
        .map_err(|e| format!("{label} baseline health: {e}"))?;
    if !baseline.ready() {
        let _ = h.shutdown().await;
        return Err(format!("{label}: baseline health not Ready: {baseline}").into());
    }
    h.stop_daemon().await?;
    let damaged = corrupt_entities_on_disk(&h.database_path)?;
    if damaged == 0 {
        return Err(format!("{label}: expected >= 1 entity row to corrupt on disk").into());
    }
    h.restart_daemon(CASE_RPC_TIMEOUT).await?;
    let reopened = health(&mut h)
        .await
        .map_err(|e| format!("{label} reopened health: {e}"))?;
    if reopened.status == v1::HealthStatus::NotReady as i32 {
        let _ = h.shutdown().await;
        return Err(format!(
            "{label}: restarted daemon was already NotReady before read: {reopened}"
        )
        .into());
    }
    if arm_policy_defect_too {
        let control = h
            .temp
            .path
            .join(row_policy_defects::ROW_POLICY_DEFECT_SOCKET);
        send_control(&control, &format!("integrity {CALLER_D}")).await?;
    }
    let options = QueryOptions::new()
        .with_maximum_attempts(one_attempt())
        .read_after_commit(head);
    let query = NamedQuery::new(
        ApplicationContract::Active,
        "PageItems".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            (
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(CORRUPT_ORG)),
            ),
            ("limit".to_owned(), ApplicationValue::U64(10)),
        ]),
        None,
    )?
    .with_options(options)?;
    let answer_desc = match h.stable.execute_named_query(query, &caller).await {
        Ok(_) => {
            failures.push(format!(
                "{label}: query over corrupted entity succeeded instead of InternalDefect"
            ));
            "unexpected Ok".to_owned()
        }
        Err(error) => {
            let refusal = application_refusal(&error);
            if !refusal.internal_defect_with_incident {
                failures.push(format!(
                    "{label}: expected InternalDefect with incident ID, got {}",
                    refusal.text
                ));
            }
            refusal.text
        }
    };
    let readiness_desc =
        assert_readiness_failed_with_typed_corruption(&mut h, label, failures).await;
    let _ = h.shutdown().await;
    Ok(format!("{answer_desc}; {readiness_desc}"))
}

async fn run_corrupted_entity_get_entity_case(failures: &mut Vec<String>) -> TestResult<String> {
    let label = "corrupted entity on disk via GetEntity";
    let mut h =
        Harness::boot_with_rpc_timeout(STORAGE_CORRUPTION_FIXTURE, CASE_RPC_TIMEOUT).await?;
    let caller = h.issue_capability(CALLER_D, 0x42, true, 1_000).await?;
    let admin_reader = issue_admin_entity_reader(&mut h, 1).await?;
    let (entity_type, field_ids) = item_entity_schema(&h)?;
    let entity_key = item_entity_key(entity_type, CORRUPT_ORG, 1)?;
    h.seed_items_range(
        &caller,
        "corrupt-get-seed",
        CORRUPT_ORG,
        CALLER_D,
        1,
        1,
        "visible",
        "corrupt",
        10,
    )
    .await?;
    let baseline = health(&mut h)
        .await
        .map_err(|e| format!("{label} baseline health: {e}"))?;
    if !baseline.ready() {
        let _ = h.shutdown().await;
        return Err(format!("{label}: baseline health not Ready: {baseline}").into());
    }
    h.stop_daemon().await?;
    let damaged = corrupt_entities_on_disk(&h.database_path)?;
    if damaged == 0 {
        return Err(format!("{label}: expected >= 1 entity row to corrupt on disk").into());
    }
    h.restart_daemon(CASE_RPC_TIMEOUT).await?;
    let request = v1::GetEntityRequest {
        request_id: fresh_request_id_bytes()?,
        contract: Some(v1::ContractSelection {
            selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
        }),
        entity_type_id: entity_type.get(),
        entity_key,
        fields: Some(v1::FieldSelection { field_ids }),
    };
    let answer_desc = match h.client.get_entity(request, &admin_reader).await {
        Ok(resp) => {
            failures.push(format!(
                "{label}: GetEntity over corrupted entity returned {resp:?} instead of InternalDefect"
            ));
            "unexpected Ok".to_owned()
        }
        Err(error) => {
            let refusal = client_refusal(&error);
            if !refusal.internal_defect_with_incident {
                failures.push(format!(
                    "{label}: expected InternalDefect with incident ID, got {}",
                    refusal.text
                ));
            }
            refusal.text
        }
    };
    let readiness_desc =
        assert_readiness_failed_with_typed_corruption(&mut h, label, failures).await;
    let _ = h.shutdown().await;
    Ok(format!("{answer_desc}; {readiness_desc}"))
}

async fn assert_ready_baseline(
    h: &mut Harness,
    baseline: &HealthSnapshot,
    case: &str,
    failures: &mut Vec<String>,
) -> bool {
    match health(h).await {
        Ok(after) if after.ready() && after == *baseline => true,
        Ok(after) => {
            failures.push(format!(
                "{case}: health after case is {after}, expected Ready baseline {baseline}"
            ));
            false
        }
        Err(error) => {
            failures.push(format!("{case}: health read failed: {error}"));
            false
        }
    }
}

fn replay_request(
    org_tag: u16,
    limit: u32,
    cursor: Option<Vec<u8>>,
) -> TestResult<v1::ReplayEventsRequest> {
    Ok(v1::ReplayEventsRequest {
        request_id: fresh_request_id_bytes()?,
        selection: Some(v1::EventSelection {
            event_name: "DocRecorded".to_owned(),
            partition: vec![v1::EventPartitionComponent {
                name: "org_id".to_owned(),
                value: Some(v1::Value {
                    kind: Some(v1::value::Kind::UuidValue(org_uuid_bytes(org_tag).to_vec())),
                }),
            }],
            selected_fields: vec!["doc_id".to_owned(), "amount".to_owned()],
        }),
        after_event_id: None,
        page: Some(v1::PageRequest {
            limit: Some(limit),
            cursor,
        }),
        observed_history_incarnation: 0,
    })
}

async fn run_healthy_non_corruption_cases(failures: &mut Vec<String>) -> TestResult<Vec<String>> {
    let mut notes = Vec::new();
    let mut h =
        Harness::boot_with_rpc_timeout(STORAGE_CORRUPTION_FIXTURE, CASE_RPC_TIMEOUT).await?;
    let caller = h.issue_capability(CALLER_D, 0x43, true, 1_000).await?;
    let admin_reader = issue_admin_entity_reader(&mut h, 2).await?;
    let control = h
        .temp
        .path
        .join(row_policy_defects::ROW_POLICY_DEFECT_SOCKET);
    let (entity_type, field_ids) = item_entity_schema(&h)?;

    let item_head = h
        .seed_items_range(
            &caller,
            "healthy-items",
            HEALTHY_ITEM_ORG,
            CALLER_D,
            1,
            3,
            "visible",
            "healthy",
            10,
        )
        .await?;
    let _event_commit = h
        .record_events(
            &caller,
            "healthy-events",
            HEALTHY_EVENT_ORG,
            &[(1, CALLER_D, 11), (2, CALLER_D, 22), (3, CALLER_D, 33)],
        )
        .await?;
    let baseline = health(&mut h)
        .await
        .map_err(|e| format!("non-corruption baseline health: {e}"))?;
    if !baseline.ready() {
        let _ = h.shutdown().await;
        return Err(format!("non-corruption baseline not Ready: {baseline}").into());
    }

    // 1. Invalid continuations on ExecuteQuery (garbage bytes + tampered real cursor).
    let first_query = NamedQuery::new(
        ApplicationContract::Active,
        "PageItems".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            (
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(HEALTHY_ITEM_ORG)),
            ),
            ("limit".to_owned(), ApplicationValue::U64(1)),
        ]),
        None,
    )?
    .with_options(
        QueryOptions::new()
            .with_maximum_attempts(one_attempt())
            .read_after_commit(item_head),
    )?;
    let first_page = h
        .stable
        .execute_named_query(first_query, &caller)
        .await
        .map_err(|e| format!("fetch real query cursor: {e:?}"))?;
    let real_query_cursor = first_page
        .next_cursor
        .clone()
        .ok_or("expected next_cursor from 1-row page over 3 items")?;
    let mut tampered_query_cursor = real_query_cursor.into_bytes();
    if let Some(last) = tampered_query_cursor.last_mut() {
        *last = if *last == b'A' { b'B' } else { b'A' };
    }
    let tampered_query_cursor = String::from_utf8(tampered_query_cursor)?;
    for (name, bad_cursor) in [
        (
            "query garbage continuation",
            "not-a-valid-cursor".to_owned(),
        ),
        ("query tampered real cursor", tampered_query_cursor),
    ] {
        let bad_query = NamedQuery::new(
            ApplicationContract::Active,
            "PageItems".to_owned(),
            Some(h.query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(HEALTHY_ITEM_ORG)),
                ),
                ("limit".to_owned(), ApplicationValue::U64(1)),
            ]),
            None,
        )?
        .with_options(
            QueryOptions::new()
                .with_maximum_attempts(one_attempt())
                .after(bad_cursor),
        )?;
        match h.stable.execute_named_query(bad_query, &caller).await {
            Ok(_) => failures.push(format!("{name}: succeeded instead of InvalidArgument")),
            Err(error) if !is_invalid_argument_app(&error) => failures.push(format!(
                "{name}: expected InvalidArgument/CursorInvalid, got {}",
                application_refusal(&error).text
            )),
            Err(_) => {}
        }
        assert_ready_baseline(&mut h, &baseline, name, failures).await;
        notes.push(format!("{name}: InvalidArgument, Ready"));
    }

    // 2. Invalid continuations on ReplayEvents (garbage + tampered real cursor).
    let replay_page = h
        .client
        .replay_events(replay_request(HEALTHY_EVENT_ORG, 1, None)?, &caller)
        .await
        .map_err(|e| format!("fetch real replay cursor: {e:?}"))?
        .page
        .ok_or("expected replay page")?;
    if replay_page.next_cursor.is_empty() {
        let _ = h.shutdown().await;
        return Err("expected next_cursor from 1-event replay over 3 events".into());
    }
    let mut tampered_replay_cursor = replay_page.next_cursor.clone();
    if let Some(last) = tampered_replay_cursor.last_mut() {
        *last ^= 0xFF;
    }
    for (name, bad_cursor) in [
        ("replay unknown 16-byte cursor", vec![0xCD; 16]),
        ("replay tampered real cursor", tampered_replay_cursor),
    ] {
        let res = h
            .client
            .replay_events(
                replay_request(HEALTHY_EVENT_ORG, 1, Some(bad_cursor))?,
                &caller,
            )
            .await;
        match res {
            Ok(_) => failures.push(format!("{name}: succeeded instead of InvalidArgument")),
            Err(error) if !is_invalid_argument_client(&error) => failures.push(format!(
                "{name}: expected InvalidArgument, got {}",
                client_refusal(&error).text
            )),
            Err(_) => {}
        }
        assert_ready_baseline(&mut h, &baseline, name, failures).await;
        notes.push(format!("{name}: InvalidArgument, Ready"));
    }

    // 3. Invalid continuation on ScanCommits + SeekEventStreamConsumer + malformed entity key bytes.
    let bad_scan = h
        .client
        .scan_commits(
            v1::ScanCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(1),
                    cursor: Some(vec![0xCE; 16]),
                }),
                observed_history_incarnation: None,
            },
            &admin_reader,
        )
        .await;
    match bad_scan {
        Ok(_) => failures
            .push("scan_commits invalid cursor: succeeded instead of InvalidArgument".to_owned()),
        Err(error) if !is_invalid_argument_client(&error) => failures.push(format!(
            "scan_commits invalid cursor: expected InvalidArgument, got {}",
            client_refusal(&error).text
        )),
        Err(_) => {}
    }
    assert_ready_baseline(&mut h, &baseline, "scan_commits invalid cursor", failures).await;
    notes.push("scan_commits invalid cursor: InvalidArgument, Ready".to_owned());

    let bad_seek = h
        .client
        .seek_event_stream_consumer(
            v1::SeekEventStreamConsumerRequest {
                request_id: fresh_request_id_bytes()?,
                selection: Some(v1::EventConsumerSelection {
                    reactive_module_hash: h.reactive_module_hash.to_vec(),
                    operation_name: "DocStream".to_owned(),
                    parameters: vec![v1::EventConsumerParameter {
                        name: "org_id".to_owned(),
                        value: Some(v1::Value {
                            kind: Some(v1::value::Kind::UuidValue(
                                org_uuid_bytes(HEALTHY_EVENT_ORG).to_vec(),
                            )),
                        }),
                    }],
                    consumer_name: "invalid-cursor-seek".to_owned(),
                }),
                checkpoint: None,
                progress_cursor: vec![0xCF; 16],
            },
            &caller,
        )
        .await;
    match bad_seek {
        Ok(_) => failures.push(
            "seek_event_stream_consumer invalid cursor: succeeded instead of InvalidArgument"
                .to_owned(),
        ),
        Err(error) if !is_invalid_argument_client(&error) => failures.push(format!(
            "seek_event_stream_consumer invalid cursor: expected InvalidArgument, got {}",
            client_refusal(&error).text
        )),
        Err(_) => {}
    }
    assert_ready_baseline(&mut h, &baseline, "consumer invalid cursor", failures).await;
    notes.push("consumer invalid cursor: InvalidArgument, Ready".to_owned());

    // Malformed entity key bytes in a request reaching the server (not corruption).
    let mut malformed_key = EntityKeyBuilder::new(entity_type);
    malformed_key.push_u64(1)?;
    let bad_req = h
        .client
        .get_entity(
            v1::GetEntityRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(v1::ContractSelection {
                    selection: Some(v1::contract_selection::Selection::Active(v1::Unit {})),
                }),
                entity_type_id: entity_type.get(),
                entity_key: malformed_key.finish()?.into_bytes(),
                fields: Some(v1::FieldSelection {
                    field_ids: field_ids.clone(),
                }),
            },
            &admin_reader,
        )
        .await;
    match bad_req {
        Ok(_) => failures
            .push("malformed request bytes: succeeded instead of InvalidArgument".to_owned()),
        Err(error) if !is_invalid_argument_client(&error) => failures.push(format!(
            "malformed request bytes: expected InvalidArgument, got {}",
            client_refusal(&error).text
        )),
        Err(_) => {}
    }
    assert_ready_baseline(&mut h, &baseline, "malformed request bytes", failures).await;
    notes.push("malformed request bytes: InvalidArgument, Ready".to_owned());

    // 4. Transient I/O (`StorageErrorKind::Unavailable`) -> retryable StorageUnavailable, Ready.
    // Wait for the projection to settle over HEALTHY_ITEM_ORG so background workers
    // are idle on that row before we arm the exact entity key.
    let settle_query = ProjectedQuery::new(
        ApplicationContract::Active,
        "item_metrics".to_owned(),
        ApplicationValue::Uuid(org_uuid(HEALTHY_ITEM_ORG)),
    )?
    .select(vec!["score".to_owned()])
    .limit(Some(8))
    .freshness(FreshnessPolicy::Available);
    let settle_by = std::time::Instant::now() + PROJECTION_SETTLE;
    loop {
        match h
            .stable
            .execute_projected_query(settle_query.clone(), &caller)
            .await
        {
            Ok(ProjectedQueryOutcome::Ready { frontier, .. })
                if matches!(
                    frontier.position(),
                    FrontierPosition::AppliedThrough(sequence) if sequence.get() >= item_head
                ) =>
            {
                break;
            }
            _ if std::time::Instant::now() < settle_by => tokio::task::yield_now().await,
            other => {
                let _ = h.shutdown().await;
                return Err(format!("transient-io preflight projection settle: {other:?}").into());
            }
        }
    }
    let io_query = NamedQuery::new(
        ApplicationContract::Active,
        "PageItems".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            (
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(HEALTHY_ITEM_ORG)),
            ),
            ("limit".to_owned(), ApplicationValue::U64(10)),
        ]),
        None,
    )?
    .with_options(
        QueryOptions::new()
            .with_maximum_attempts(one_attempt())
            .read_after_commit(item_head),
    )?;
    let target_key = item_entity_key(entity_type, HEALTHY_ITEM_ORG, 1)?;
    // Server read_retry retries BackendUnavailable up to MAX_READ_ATTEMPTS (3);
    // arming 3 consecutive transient I/O errors exhausts server-side retries and
    // surfaces retryable StorageUnavailable to the caller.
    send_control(
        &control,
        &format!("transient-io {} 3", hex_encode(&target_key)),
    )
    .await?;
    match h
        .stable
        .execute_named_query(io_query.clone(), &caller)
        .await
    {
        Ok(_) => {
            failures.push("transient I/O query: succeeded instead of StorageUnavailable".to_owned())
        }
        Err(error) if !is_storage_unavailable_app(&error) => failures.push(format!(
            "transient I/O query: expected StorageUnavailable, got {}",
            application_refusal(&error).text
        )),
        Err(_) => {}
    }
    let cleared = send_control(&control, "clear").await?;
    if cleared != "ok" {
        failures.push(format!(
            "transient I/O query: arm was not consumed ({cleared})"
        ));
    }
    assert_ready_baseline(&mut h, &baseline, "transient I/O query", failures).await;
    if let Err(error) = h.stable.execute_named_query(io_query, &caller).await {
        failures.push(format!(
            "transient I/O retry failed: {}",
            application_refusal(&error).text
        ));
    }
    notes.push("transient I/O: StorageUnavailable, Ready, retry succeeded".to_owned());

    // 5. Absent anchor row is ordinary absence (ADR-0427 decision 2), health stays Ready.
    let _anchor_commit = h
        .record_events(
            &caller,
            "absent-anchor-event",
            ABSENT_ANCHOR_ORG,
            &[(1, CALLER_D, 77)],
        )
        .await?;
    let delete_cmd = ApplicationCommand::new(
        "DeleteEventDoc",
        Some(1),
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("delete-anchor-doc-1".to_owned()),
            ),
            (
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(ABSENT_ANCHOR_ORG)),
            ),
            ("doc_id".to_owned(), ApplicationValue::U64(1)),
        ]),
    )?;
    let _delete_res = h
        .stable
        .execute_command(delete_cmd, one_attempt(), &caller)
        .await
        .map_err(|e| format!("delete anchor EventDoc: {e:?}"))?;
    let absent_replay = h
        .client
        .replay_events(replay_request(ABSENT_ANCHOR_ORG, 10, None)?, &caller)
        .await;
    match absent_replay {
        Ok(resp) if resp.page.as_ref().is_some_and(|p| p.items.is_empty()) => {}
        other => failures.push(format!(
            "absent anchor row: expected empty ordinary absence page, got {other:?}"
        )),
    }
    assert_ready_baseline(&mut h, &baseline, "absent anchor row", failures).await;
    notes.push("absent anchor row: ordinary absence, Ready".to_owned());

    // 6. Consumer whose next event's policy yields Integrity answers InternalDefect on
    // each attempt, does NOT advance, leaves health Ready, and delivers once repaired.
    let stall_commit = h
        .record_events(
            &caller,
            "consumer-stall-events",
            CONSUMER_STALL_ORG,
            &[(1, CALLER_D, 101)],
        )
        .await?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocStream",
            BTreeMap::from([(
                "org_id".to_owned(),
                ApplicationValue::Uuid(org_uuid(CONSUMER_STALL_ORG)),
            )]),
        )?,
        "stall-on-integrity-consumer",
    )?;
    let pull_opts = EventConsumerOptions {
        batch_limit: 4,
        in_flight_limit: 4,
        lease_seconds: 60,
        maximum_wait_nanos: 0,
    };
    for attempt in 1..=2 {
        send_control(&control, &format!("integrity {CALLER_D}")).await?;
        match h
            .stable
            .consume_event_stream(&consumer, pull_opts, &caller)
            .await
        {
            Ok(_) => failures.push(format!(
                "consumer stall attempt {attempt}: succeeded instead of InternalDefect"
            )),
            Err(error) => {
                let refusal = application_refusal(&error);
                if !refusal.internal_defect_with_incident {
                    failures.push(format!(
                        "consumer stall attempt {attempt}: expected InternalDefect with incident ID, got {}",
                        refusal.text
                    ));
                }
            }
        }
        let cleared = send_control(&control, "clear").await?;
        if cleared != "ok" {
            failures.push(format!(
                "consumer stall attempt {attempt}: arm was not consumed ({cleared})"
            ));
        }
        assert_ready_baseline(
            &mut h,
            &baseline,
            "consumer stall on policy Integrity",
            failures,
        )
        .await;
    }
    match h
        .stable
        .consume_event_stream(&consumer, pull_opts, &caller)
        .await
    {
        Ok(batch)
            if batch.events.len() == 1
                && batch.events[0].event.id.commit_sequence == stall_commit => {}
        other => failures.push(format!(
            "consumer stall recovery: expected 1 unskipped event delivery at commit {stall_commit}, got {other:?}"
        )),
    }
    assert_ready_baseline(&mut h, &baseline, "consumer stall recovery", failures).await;
    notes.push(
        "consumer stall on policy Integrity: InternalDefect x2 without advancing, then delivered, Ready"
            .to_owned(),
    );

    // 7. Policy Integrity defect on ReplayEvents leaves health Ready (RED on unpatched code).
    send_control(&control, &format!("integrity {CALLER_D}")).await?;
    let replay_defect = h
        .client
        .replay_events(replay_request(HEALTHY_EVENT_ORG, 10, None)?, &caller)
        .await;
    match replay_defect {
        Ok(_) => {
            failures.push("replay policy Integrity: succeeded instead of InternalDefect".to_owned())
        }
        Err(error) => {
            let refusal = client_refusal(&error);
            if !refusal.internal_defect_with_incident {
                failures.push(format!(
                    "replay policy Integrity: expected InternalDefect with incident ID, got {}",
                    refusal.text
                ));
            }
        }
    }
    let _ = send_control(&control, "clear").await;
    let replay_ready =
        assert_ready_baseline(&mut h, &baseline, "replay policy Integrity", failures).await;
    notes.push(format!(
        "replay policy Integrity: {}",
        if replay_ready {
            "Ready"
        } else {
            "FAILED readiness"
        }
    ));

    let _ = h.shutdown().await;
    Ok(notes)
}

async fn run_corrupted_derived_projection_case(failures: &mut Vec<String>) -> TestResult<String> {
    let label = "corrupted derived projection on disk";
    let mut h =
        Harness::boot_with_rpc_timeout(STORAGE_CORRUPTION_FIXTURE, CASE_RPC_TIMEOUT).await?;
    let caller = h.issue_capability(CALLER_D, 0x44, true, 1_000).await?;
    let head = h
        .seed_items_range(
            &caller,
            "proj-corrupt-seed",
            PROJECTION_CORRUPT_ORG,
            CALLER_D,
            1,
            2,
            "visible",
            "proj",
            10,
        )
        .await?;
    let query = ProjectedQuery::new(
        ApplicationContract::Active,
        "item_metrics".to_owned(),
        ApplicationValue::Uuid(org_uuid(PROJECTION_CORRUPT_ORG)),
    )?
    .select(vec!["score".to_owned()])
    .limit(Some(8))
    .freshness(FreshnessPolicy::Available);
    let settle_by = std::time::Instant::now() + PROJECTION_SETTLE;
    loop {
        match h
            .stable
            .execute_projected_query(query.clone(), &caller)
            .await
        {
            Ok(ProjectedQueryOutcome::Ready { frontier, .. })
                if matches!(
                    frontier.position(),
                    FrontierPosition::AppliedThrough(sequence) if sequence.get() >= head
                ) =>
            {
                break;
            }
            Ok(
                ProjectedQueryOutcome::Ready { .. }
                | ProjectedQueryOutcome::Building { .. }
                | ProjectedQueryOutcome::Lagging { .. },
            ) if std::time::Instant::now() < settle_by => {
                tokio::task::yield_now().await;
            }
            other => {
                let _ = h.shutdown().await;
                return Err(format!(
                    "{label}: projection never settled before corruption: {other:?}"
                )
                .into());
            }
        }
    }
    h.stop_daemon().await?;
    let corrupted_files = corrupt_derived_projection_on_disk(&h.projections_path)?;
    if corrupted_files == 0 {
        return Err(format!(
            "{label}: expected >= 1 derived projection file under {}",
            h.projections_path.display()
        )
        .into());
    }
    h.restart_daemon(CASE_RPC_TIMEOUT).await?;
    let rebuild_deadline = tokio::time::Instant::now() + PROJECTION_SETTLE;
    let final_health = loop {
        match health(&mut h).await {
            Ok(snapshot) => {
                use v1::HealthComponentKind::{AuthoritativeStorage, Catalog, CommitCoordinator};
                let auth_ok = [AuthoritativeStorage, Catalog, CommitCoordinator]
                    .into_iter()
                    .all(|kind| {
                        snapshot.component(kind) == Some(v1::HealthComponentStatus::Healthy as i32)
                    });
                if !auth_ok || snapshot.status == v1::HealthStatus::NotReady as i32 {
                    failures.push(format!(
                        "{label}: corrupted derived projection failed authoritative readiness: {snapshot}"
                    ));
                    break snapshot.to_string();
                }
                if snapshot.ready() {
                    break snapshot.to_string();
                }
                if tokio::time::Instant::now() >= rebuild_deadline {
                    failures.push(format!(
                        "{label}: projection did not recover to Ready within deadline: {snapshot}"
                    ));
                    break snapshot.to_string();
                }
                tokio::task::yield_now().await;
            }
            Err(error) => {
                failures.push(format!(
                    "{label}: daemon stopped after derived projection corruption: {error}"
                ));
                break error;
            }
        }
    };
    let log = fs::read_to_string(h.temp.path.join("daemon.stderr")).unwrap_or_default();
    if log.contains("\"kind\":\"AuthoritativeReadinessFailed\"") {
        failures.push(format!(
            "{label}: daemon emitted AuthoritativeReadinessFailed for derived projection corruption"
        ));
    }
    let _ = h.shutdown().await;
    Ok(format!(
        "corrupted {corrupted_files} derived projection file(s); recovered: {final_health}"
    ))
}

/// `OBL-0428-6`: Through a real `riffdbd` restarted over a record corrupted on
/// disk, readiness fails with a typed corruption cause; an invalid continuation
/// answers `InvalidArgument` and every other `ADR-0428` decision 5 class leaves
/// health `Ready`.
// req: RAP-017
pub(super) async fn only_authoritative_storage_corruption_fails_readiness() -> TestResult<()> {
    let mut failures = Vec::new();
    let mut report = String::from("OBL-0428-6 case outcomes:\n");

    let query_corrupt = run_corrupted_entity_query_case(false, &mut failures).await?;
    let _ = writeln!(report, "  corrupted entity (ExecuteQuery): {query_corrupt}");

    let get_corrupt = run_corrupted_entity_get_entity_case(&mut failures).await?;
    let _ = writeln!(report, "  corrupted entity (GetEntity): {get_corrupt}");

    let precedence = run_corrupted_entity_query_case(true, &mut failures).await?;
    let _ = writeln!(
        report,
        "  corrupted entity + policy defect precedence: {precedence}"
    );

    let healthy_notes = run_healthy_non_corruption_cases(&mut failures).await?;
    for note in healthy_notes {
        let _ = writeln!(report, "  {note}");
    }

    let proj_corrupt = run_corrupted_derived_projection_case(&mut failures).await?;
    let _ = writeln!(report, "  derived projection corruption: {proj_corrupt}");

    eprintln!("{report}");
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!("{report}failures:\n  {}", failures.join("\n  ")).into())
    }
}
