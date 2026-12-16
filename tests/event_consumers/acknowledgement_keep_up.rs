#![cfg(any(target_os = "linux", target_os = "macos"))]
#![forbid(unsafe_code)]

//! Real-daemon proofs of ADR-0421 decisions 5 and 6 (`OBL-0421-6` and
//! `OBL-0421-9`):
//! - Under production durability (`Standard`), an acknowledgement commits one
//!   `EventConsumerTransition` journal frame holding `Started`, the consumer
//!   transition, and `Succeeded` (with zero separate audit frames), a request
//!   that changes nothing commits one fused `Started` + `Succeeded` audit pair
//!   frame, and the lane census records one group sync per acknowledgement.
//! - In release and debug, a serial consumer pulling up to 64 and acknowledging
//!   each pull in one request sustains at least twice its partition's event
//!   rate under 32 unpaced writers for 60 s, and its checkpoint reaches the
//!   head within 5 s of the load stopping.
// req: CON-002, CON-003, CON-004, CON-005, CON-007, CON-008
#[allow(dead_code, reason = "uses shared ADR-0418/0421 daemon helpers")]
#[path = "../outbox/journaled_support.rs"]
mod journaled_support;
#[allow(dead_code, reason = "uses shared journal daemon harness")]
#[path = "../storage_recovery/journal_daemon_support.rs"]
mod support;

use std::collections::BTreeMap;
use std::fs::File;
use std::net::SocketAddr;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use journaled_support::*;
use riffdb_catalog::validate_catalog_history;
use riffdb_client_rust::generated::legal_spend::{AllocateBudget, Amount, CreateBudget};
use riffdb_client_rust::{CallMetadata, generate_capability_id};
use riffdb_proto::v1;
use riffdb_storage_api::{
    AuthoritativeNamespaceV1 as N, ChangelogAttributionV3 as A, EvidencePageLimit,
    ReadableCapabilityDigestInventory, ReadableDigestKey, ReadableIdempotencyDigestInventory,
    StartupValidationInputs, StructuralEvidenceCursor, StructuralEvidenceOpen,
    StructuralEvidencePage, StructuralEvidenceSession, decode_service_audit_record,
};
use riffdb_storage_redb::{RedbOperationalPorts, RedbStore};
use riffdb_types::{DigestKeyId, ServiceAuditPhaseV1, ServiceOperationV1, Timestamp};
use support::*;

const EXTENT_DATA_OFFSET: u64 = 8 * 1024;
const EXTENT_FRAME_HEADER_BYTES: usize = 128;
const EXTENT_FRAME_MAGIC: &[u8; 8] = b"RDBJPF03";
const EXTENT_FRAME_VERSION_V4: u16 = 4;
const EXTENT_FRAME_CODEC_LZ4_BLOCK_V1: u8 = 1;
const SEALED_FOOTER_MAGIC: &[u8; 8] = b"RDBJSF04";
const LOGICAL_FRAME_MAGIC: &[u8; 8] = b"RDBFRM01";
const KIND_SERVICE_AUDIT: u8 = 2;
const KIND_EVENT_CONSUMER_TRANSITION: u8 = 7;

const CLIENTS: u64 = 32;
const PRESEED_DURATION: Duration = Duration::from_millis(3_500);
const LOAD_DURATION: Duration = Duration::from_secs(60);
const HEAD_REACHED_WITHIN: Duration = Duration::from_secs(5);
const CONSUMER_BATCH: u32 = 64;
const CONNECTION_LIFETIME: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ObservedJournalFrame {
    kind: u8,
    format_version: u16,
    predecessor_admin: u64,
    covered_admin: u64,
    transition_count: u16,
    command_count: u16,
    audit_count: u16,
}

fn read_u16_be(bytes: &[u8], offset: usize) -> TestResult<u16> {
    let slice = bytes
        .get(offset..offset + 2)
        .ok_or_else(|| failure("truncated u16"))?;
    Ok(u16::from_be_bytes([slice[0], slice[1]]))
}

fn read_u32_be(bytes: &[u8], offset: usize) -> TestResult<u32> {
    let slice = bytes
        .get(offset..offset + 4)
        .ok_or_else(|| failure("truncated u32"))?;
    Ok(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64_be(bytes: &[u8], offset: usize) -> TestResult<u64> {
    let slice = bytes
        .get(offset..offset + 8)
        .ok_or_else(|| failure("truncated u64"))?;
    let mut arr = [0_u8; 8];
    arr.copy_from_slice(slice);
    Ok(u64::from_be_bytes(arr))
}

fn decompress_lz4_block(input: &[u8], expected_len: usize) -> TestResult<Vec<u8>> {
    let mut out = Vec::with_capacity(expected_len);
    let mut pos = 0_usize;
    while pos < input.len() {
        let token = input[pos];
        pos += 1;
        let mut lit_len = usize::from(token >> 4);
        if lit_len == 15 {
            loop {
                let extra = *input
                    .get(pos)
                    .ok_or_else(|| failure("truncated lz4 literal length"))?;
                pos += 1;
                lit_len += usize::from(extra);
                if extra != 255 {
                    break;
                }
            }
        }
        let lit_end = pos + lit_len;
        let lit = input
            .get(pos..lit_end)
            .ok_or_else(|| failure("truncated lz4 literals"))?;
        out.extend_from_slice(lit);
        pos = lit_end;
        if pos == input.len() {
            break;
        }
        let offset_bytes = input
            .get(pos..pos + 2)
            .ok_or_else(|| failure("truncated lz4 offset"))?;
        let offset = usize::from(u16::from_le_bytes([offset_bytes[0], offset_bytes[1]]));
        pos += 2;
        if offset == 0 || offset > out.len() {
            return Err(failure("invalid lz4 match offset"));
        }
        let mut match_len = usize::from(token & 0x0f) + 4;
        if (token & 0x0f) == 15 {
            loop {
                let extra = *input
                    .get(pos)
                    .ok_or_else(|| failure("truncated lz4 match length"))?;
                pos += 1;
                match_len += usize::from(extra);
                if extra != 255 {
                    break;
                }
            }
        }
        let start = out.len() - offset;
        for src in start..start + match_len {
            let byte = out[src];
            out.push(byte);
        }
    }
    if out.len() != expected_len {
        return Err(failure(format!(
            "lz4 decompressed length {} != expected {expected_len}",
            out.len()
        )));
    }
    Ok(out)
}

/// Scans the active `<database>.riffjournal` extent's physical frames in disk
/// order, returning each logical frame's header fields.
fn active_extent_frames(database_path: &Path) -> TestResult<Vec<ObservedJournalFrame>> {
    let name = database_path
        .file_name()
        .ok_or_else(|| failure("database filename"))?
        .to_string_lossy();
    let journal_path = database_path.with_file_name(format!("{name}.riffjournal"));
    let file = File::open(&journal_path)?;
    let file_len = file.metadata()?.len();
    let mut position = EXTENT_DATA_OFFSET;
    let mut active_generation: Option<u64> = None;
    let mut frames = Vec::new();

    while position + (EXTENT_FRAME_HEADER_BYTES as u64) <= file_len {
        let mut phys = [0_u8; EXTENT_FRAME_HEADER_BYTES];
        file.read_exact_at(&mut phys, position)?;
        if phys.iter().all(|b| *b == 0) || &phys[..8] == SEALED_FOOTER_MAGIC {
            break;
        }
        if &phys[..8] != EXTENT_FRAME_MAGIC {
            break;
        }
        let phys_version = read_u16_be(&phys, 8)?;
        let generation = read_u64_be(&phys, 12)?;
        if let Some(expected) = active_generation {
            if generation != expected {
                break;
            }
        } else {
            active_generation = Some(generation);
        }
        let header_bytes = usize::from(read_u16_be(&phys, 10)?);
        let encoded_len = usize::try_from(read_u32_be(&phys, 28)?)?;
        let padded_len = u64::from(read_u32_be(&phys, 32)?);
        if padded_len == 0 || encoded_len == 0 {
            return Err(failure("invalid physical journal frame lengths"));
        }
        let logical_bytes = if phys_version == EXTENT_FRAME_VERSION_V4
            && phys[100] == EXTENT_FRAME_CODEC_LZ4_BLOCK_V1
        {
            let uncompressed_len = usize::try_from(read_u32_be(&phys, 101)?)?;
            let mut compressed = vec![0_u8; encoded_len];
            file.read_exact_at(&mut compressed, position + u64::try_from(header_bytes)?)?;
            decompress_lz4_block(&compressed, uncompressed_len)?
        } else {
            if encoded_len < 76 {
                return Err(failure("invalid physical journal frame lengths"));
            }
            let mut logical_head = vec![0_u8; 76];
            file.read_exact_at(&mut logical_head, position + u64::try_from(header_bytes)?)?;
            logical_head
        };
        if logical_bytes.len() < 76 || &logical_bytes[..8] != LOGICAL_FRAME_MAGIC {
            return Err(failure("unexpected logical journal frame magic"));
        }
        frames.push(ObservedJournalFrame {
            format_version: read_u16_be(&logical_bytes, 8)?,
            kind: logical_bytes[26],
            predecessor_admin: read_u64_be(&logical_bytes, 44)?,
            covered_admin: read_u64_be(&logical_bytes, 52)?,
            transition_count: read_u16_be(&logical_bytes, 60)?,
            command_count: read_u16_be(&logical_bytes, 62)?,
            audit_count: read_u16_be(&logical_bytes, 64)?,
        });
        position += padded_len;
    }
    Ok(frames)
}

fn frame_census(lines: &[String]) -> TestResult<BTreeMap<String, u64>> {
    let line = lines
        .iter()
        .rev()
        .find_map(|line| {
            line.find("riffdb-outbox-transition-frames-v1")
                .map(|start| &line[start..])
        })
        .ok_or_else(|| failure("the daemon emitted no outbox transition frame census"))?;
    let mut values = BTreeMap::new();
    for field in line.split('\t').skip(1) {
        let (label, value) = field
            .split_once('=')
            .ok_or_else(|| failure(format!("malformed census field {field}")))?;
        let value = value
            .trim_end_matches(['"', '}'])
            .parse::<u64>()
            .map_err(|_| failure(format!("malformed census field {field}")))?;
        values.insert(label.to_owned(), value);
    }
    Ok(values)
}

fn digest_key(id: u32) -> TestResult<ReadableDigestKey> {
    Ok(ReadableDigestKey::v1(
        DigestKeyId::new(id).ok_or_else(|| failure("digest key id"))?,
    ))
}

fn open_operational(database: &Database) -> TestResult<RedbOperationalPorts> {
    let inputs = StartupValidationInputs::new(
        Timestamp::new(
            i64::try_from(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)?
                    .as_secs(),
            )?,
            0,
        )?,
        ReadableCapabilityDigestInventory::new(vec![digest_key(7)?])?,
        ReadableIdempotencyDigestInventory::new(vec![digest_key(9)?])?,
    );
    let mut session = RedbStore::open(&database.database)?.begin_structural_evidence(inputs)?;
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session.read_structural_evidence(
            cursor,
            EvidencePageLimit::new(64).ok_or_else(|| failure("page limit"))?,
        )? {
            StructuralEvidencePage::Page { findings, next, .. } => {
                if !findings.is_empty() {
                    return Err(failure(format!("structural findings: {findings:?}")));
                }
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_, history_end) = validate_catalog_history(&mut session)?.into_parts();
    Ok(session
        .finish(end, history_end)?
        .into_parts()
        .3
        .into_operational_after_catalog_validation()?)
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

async fn viewer_without_consume_authority(
    database: &Database,
    address: SocketAddr,
) -> TestResult<CallMetadata> {
    use riffdb_client_rust::{BearerCredential, CallMetadata};
    use v1::capability_permission::Permission;

    let root = database.authenticated()?;
    let mut client = connect(address).await?;
    let created = rpc(
        "health-only viewer capability",
        client.create_capability(
            v1::CreateCapabilityRequest {
                request_id: request_id()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.into_bytes().to_vec(),
                principal_id: "ack-unauth-viewer".to_owned(),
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
                    permissions: vec![v1::CapabilityPermission {
                        permission: Some(Permission::ReadHealth(v1::Unit {})),
                    }],
                    field_visibility: Vec::new(),
                    max_scan_rows: 100,
                    approval_required: Vec::new(),
                    row_policy: None,
                    export: None,
                    reimport: None,
                    vector_inspection: None,
                }),
                rotates_capability_id: None,
            },
            &root,
        ),
    )
    .await?;
    let Some(v1::create_capability_response::Result::Normal(result)) = created.result else {
        return Err(failure("viewer capability used wrong result family"));
    };
    let Some(v1::normal_create_capability_result::Result::Created(created)) = result.result else {
        return Err(failure("viewer capability was not created"));
    };
    Ok(CallMetadata::authenticated(BearerCredential::new(
        &created.token,
    )?))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_acknowledgement_commits_its_audit_pair_in_its_transition_frame() -> TestResult<()>
{
    // Session 1: seed 64 events on partition 0 and 16 events on partition 1,
    // wait for the outbox spool to go idle, pull 64 leases on partition 0 and
    // 16 leases on partition 1 durably, mint a health-only viewer lacking
    // ConsumeEventStream authority, and shut down cleanly so session 2 performs
    // ONLY the measured acknowledgement requests.
    let mut database = Database::with_outbox("ack-one-frame-census", Profile::Standard)?;
    let setup = database.spawn(None)?;
    let setup_addr = setup.address()?;
    database
        .bootstrap_and_deploy_source(setup_addr, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let root = database.authenticated()?;
    let mut client = connect(setup_addr).await?;
    for (partition, count) in [(0_u64, 64_u64), (1_u64, 16_u64)] {
        let budget = execute_raw(&mut client, &budget_for(partition), &root).await?;
        if budget.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure("budget creation did not commit"));
        }
        for ordinal in 0..count {
            let response =
                execute_raw(&mut client, &allocation_for(partition, ordinal), &root).await?;
            if response.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
                return Err(failure("allocation did not commit"));
            }
        }
    }
    database.wait_for_outbox_idle(setup_addr).await?;
    let (module_hash, consumer) = consumer_metadata(&database, setup_addr).await?;
    let unauth_viewer = viewer_without_consume_authority(&database, setup_addr).await?;

    let pulled_p0 = rpc(
        "pull 64 leases on partition 0",
        client.consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(consumer_selection(&module_hash, 0)),
                batch_limit: 64,
                in_flight_limit: 64,
                lease_seconds: 600,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &consumer,
        ),
    )
    .await?;
    if pulled_p0.events.len() != 64 {
        return Err(failure(format!(
            "expected 64 pulled events on partition 0, found {}",
            pulled_p0.events.len()
        )));
    }
    let history_incarnation = pulled_p0
        .status
        .as_ref()
        .map_or(0, |status| status.history_incarnation);
    let leases_p0: Vec<v1::EventLeaseEvidence> = pulled_p0
        .events
        .into_iter()
        .map(|consumed| {
            let event = consumed
                .event
                .ok_or_else(|| failure("consumed event body"))?;
            Ok(v1::EventLeaseEvidence {
                event_id: event.event_id,
                lease_token: consumed.lease_token,
            })
        })
        .collect::<TestResult<Vec<_>>>()?;

    let pulled_p1 = rpc(
        "pull 16 leases on partition 1",
        client.consume_event_stream(
            v1::ConsumeEventStreamRequest {
                request_id: request_id()?,
                selection: Some(consumer_selection(&module_hash, 1)),
                batch_limit: 16,
                in_flight_limit: 16,
                lease_seconds: 600,
                maximum_wait_nanos: 0,
                progress_cursor: Vec::new(),
            },
            &consumer,
        ),
    )
    .await?;
    if pulled_p1.events.len() != 16 {
        return Err(failure(format!(
            "expected 16 pulled events on partition 1, found {}",
            pulled_p1.events.len()
        )));
    }
    let leases_p1: Vec<v1::EventLeaseEvidence> = pulled_p1
        .events
        .into_iter()
        .map(|consumed| {
            let event = consumed
                .event
                .ok_or_else(|| failure("consumed event body"))?;
            Ok(v1::EventLeaseEvidence {
                event_id: event.event_id,
                lease_token: consumed.lease_token,
            })
        })
        .collect::<TestResult<Vec<_>>>()?;

    drop(client);
    setup.shutdown()?;

    let baseline_tail = {
        let ports = open_operational(&database)?;
        let snap = ports.published_changelog_snapshot_v3()?;
        let state = snap.authoritative_state_v3()?;
        (state.history().lineage(), state.history().tail())
    };

    // Session 2: execute 7 acknowledgement RPCs:
    //  1. 64-lease applied batch on partition 0 -> 1 EventConsumerTransition frame (+1 sync)
    //  2. 8-lease applied batch on partition 1 -> 1 EventConsumerTransition frame (+1 sync)
    //  3. 8-lease zero-change retry on partition 0 -> 1 ServiceAudit pair frame (+1 sync)
    //  4. Reused request_id (`req_1`) against live leases on partition 1 -> Validation, 0 frames (+0 syncs)
    //  5. Pre-admission validation refusal (non-stream event above checkpoint) -> 1 Started+Failed ServiceAudit frame (+1 sync)
    //  6. Unauthorized acknowledgement (`unauth_viewer`) -> 1 Denied ServiceAudit frame (+1 sync)
    //  7. Remaining 8 live leases on partition 1 still intact and applied -> 1 EventConsumerTransition frame (+1 sync)
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    let mut ack_client = connect(address).await?;

    // 1. Applied 64-lease batch on partition 0.
    let before_1 = active_extent_frames(&database.database)?.len();
    let req_1 = *generate_capability_id()?.as_bytes();
    let ans_1 = rpc(
        "acknowledge 64-lease batch 1",
        ack_client.acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: req_1.to_vec(),
                selection: Some(consumer_selection(&module_hash, 0)),
                history_incarnation,
                leases: leases_p0.clone(),
            },
            &consumer,
        ),
    )
    .await?;
    if ans_1.acknowledgements.len() != 64
        || !ans_1
            .acknowledgements
            .iter()
            .all(|a| a.result == v1::EventConsumerMutationResult::Applied as i32)
    {
        return Err(failure("64-lease batch 1 did not apply every lease"));
    }
    let frames_after_1 = active_extent_frames(&database.database)?;
    let delta_1 = &frames_after_1[before_1..];
    if delta_1.len() != 1
        || delta_1[0].kind != KIND_EVENT_CONSUMER_TRANSITION
        || delta_1[0].audit_count != 2
        || delta_1[0].transition_count != 1
        || delta_1[0].command_count != 0
        || delta_1[0].covered_admin != delta_1[0].predecessor_admin + 2
    {
        return Err(failure(format!(
            "applied 64-lease batch 1 must write exactly 1 EventConsumerTransition frame carrying \
             2 audit rows (Started and Succeeded) and 0 separate audit frames; observed frames: \
             {delta_1:?}"
        )));
    }

    // 2. Applied 8-lease batch on partition 1 (leaving 8 live leases).
    let before_2 = frames_after_1.len();
    let req_2 = *generate_capability_id()?.as_bytes();
    let ans_2 = rpc(
        "acknowledge 8-lease batch 2",
        ack_client.acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: req_2.to_vec(),
                selection: Some(consumer_selection(&module_hash, 1)),
                history_incarnation,
                leases: leases_p1[..8].to_vec(),
            },
            &consumer,
        ),
    )
    .await?;
    if !ans_2
        .acknowledgements
        .iter()
        .all(|a| a.result == v1::EventConsumerMutationResult::Applied as i32)
    {
        return Err(failure("batch 2 did not apply every lease"));
    }
    let frames_after_2 = active_extent_frames(&database.database)?;
    let delta_2 = &frames_after_2[before_2..];
    if delta_2.len() != 1
        || delta_2[0].kind != KIND_EVENT_CONSUMER_TRANSITION
        || delta_2[0].audit_count != 2
        || delta_2[0].transition_count != 1
        || delta_2[0].command_count != 0
        || delta_2[0].covered_admin != delta_2[0].predecessor_admin + 2
    {
        return Err(failure(format!(
            "applied batch 2 must write exactly 1 EventConsumerTransition frame carrying 2 \
             audit rows; observed frames: {delta_2:?}"
        )));
    }

    // 3. Zero-change retry on partition 0.
    let before_3 = frames_after_2.len();
    let req_noop = *generate_capability_id()?.as_bytes();
    let ans_noop = rpc(
        "no-op acknowledgement retry",
        ack_client.acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: req_noop.to_vec(),
                selection: Some(consumer_selection(&module_hash, 0)),
                history_incarnation,
                leases: leases_p0[..8].to_vec(),
            },
            &consumer,
        ),
    )
    .await?;
    if !ans_noop
        .acknowledgements
        .iter()
        .all(|a| a.result == v1::EventConsumerMutationResult::AlreadyResolved as i32)
    {
        return Err(failure("no-op retry did not answer AlreadyResolved"));
    }
    let frames_after_3 = active_extent_frames(&database.database)?;
    let delta_3 = &frames_after_3[before_3..];
    if delta_3.len() != 1
        || delta_3[0].kind != KIND_SERVICE_AUDIT
        || delta_3[0].audit_count != 2
        || delta_3[0].command_count != 0
        || delta_3[0].covered_admin != delta_3[0].predecessor_admin + 2
    {
        return Err(failure(format!(
            "a no-op acknowledgement must write 1 fused ServiceAudit pair frame (audit_count=2); \
             observed frames: {delta_3:?}"
        )));
    }

    // 4. Reused `request_id` (`req_1`) against live leases on partition 1:
    // checked under the writer lease, refused as Validation, writes ZERO frames.
    let before_4 = frames_after_3.len();
    let conflict_err = ack_client
        .acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: req_1.to_vec(),
                selection: Some(consumer_selection(&module_hash, 1)),
                history_incarnation,
                leases: leases_p1[8..].to_vec(),
            },
            &consumer,
        )
        .await
        .err()
        .ok_or_else(|| failure("reused request_id was unexpectedly accepted"))?;
    if !matches!(
        &conflict_err,
        riffdb_client_rust::ClientError::Public(error)
            if error.kind() == riffdb_errors::PublicErrorKind::Validation
    ) {
        return Err(failure(format!(
            "reused request_id must fail as Validation, got {conflict_err:?}"
        )));
    }
    let frames_after_4 = active_extent_frames(&database.database)?;
    if frames_after_4.len() != before_4 {
        return Err(failure(format!(
            "reused request_id must append 0 journal frames, observed: {:?}",
            &frames_after_4[before_4..]
        )));
    }

    // 5. Pre-admission validation refusal after `begin_compound_acknowledgement`
    // (an event_id strictly above partition 0's checkpoint naming no stream event):
    // commits 1 fused `Started + Failed` ServiceAudit frame and 0 consumer frames.
    let before_5 = frames_after_4.len();
    let req_invalid = *generate_capability_id()?.as_bytes();
    let invalid_err = ack_client
        .acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: req_invalid.to_vec(),
                selection: Some(consumer_selection(&module_hash, 0)),
                history_incarnation,
                leases: vec![v1::EventLeaseEvidence {
                    event_id: Some(v1::EventId {
                        commit_sequence: 999_999,
                        event_ordinal: 0,
                    }),
                    lease_token: vec![0x7f; 32],
                }],
            },
            &consumer,
        )
        .await
        .err()
        .ok_or_else(|| failure("non-stream event above checkpoint was unexpectedly accepted"))?;
    if !matches!(
        &invalid_err,
        riffdb_client_rust::ClientError::Public(error)
            if error.kind() == riffdb_errors::PublicErrorKind::Validation
    ) {
        return Err(failure(format!(
            "non-stream event above checkpoint must fail as Validation, got {invalid_err:?}"
        )));
    }
    let frames_after_5 = active_extent_frames(&database.database)?;
    let delta_5 = &frames_after_5[before_5..];
    if delta_5.len() != 1
        || delta_5[0].kind != KIND_SERVICE_AUDIT
        || delta_5[0].audit_count != 2
        || delta_5[0].command_count != 0
        || delta_5[0].covered_admin != delta_5[0].predecessor_admin + 2
    {
        return Err(failure(format!(
            "pre-admission validation refusal must write 1 fused Started+Failed ServiceAudit \
             frame (audit_count=2) and 0 consumer transition frames; observed: {delta_5:?}"
        )));
    }

    // 6. Unauthorized acknowledgement (`unauth_viewer` lacks ConsumeEventStream):
    // commits 1 Denied ServiceAudit frame (audit_count=1) and 0 consumer frames.
    let before_6 = frames_after_5.len();
    let req_denied = *generate_capability_id()?.as_bytes();
    let denied_err = ack_client
        .acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: req_denied.to_vec(),
                selection: Some(consumer_selection(&module_hash, 1)),
                history_incarnation,
                leases: leases_p1[8..].to_vec(),
            },
            &unauth_viewer,
        )
        .await
        .err()
        .ok_or_else(|| failure("unauthorized acknowledgement was unexpectedly accepted"))?;
    if !matches!(
        &denied_err,
        riffdb_client_rust::ClientError::Public(error)
            if error.kind() == riffdb_errors::PublicErrorKind::AuthorizationDenied
    ) {
        return Err(failure(format!(
            "unauthorized acknowledgement must fail as AuthorizationDenied, got {denied_err:?}"
        )));
    }
    let frames_after_6 = active_extent_frames(&database.database)?;
    let delta_6 = &frames_after_6[before_6..];
    if delta_6.len() != 1
        || delta_6[0].kind != KIND_SERVICE_AUDIT
        || delta_6[0].audit_count != 1
        || delta_6[0].command_count != 0
        || delta_6[0].covered_admin != delta_6[0].predecessor_admin + 1
    {
        return Err(failure(format!(
            "unauthorized acknowledgement must write 1 Denied ServiceAudit frame (audit_count=1) \
             and 0 consumer transition frames; observed: {delta_6:?}"
        )));
    }

    // 7. Acknowledge the remaining 8 live leases on partition 1, proving
    // neither the reused request_id nor the unauthorized attempt mutated them.
    let before_7 = frames_after_6.len();
    let req_3 = *generate_capability_id()?.as_bytes();
    let ans_3 = rpc(
        "acknowledge remaining 8 leases on partition 1",
        ack_client.acknowledge_event_stream(
            v1::AcknowledgeEventStreamRequest {
                request_id: req_3.to_vec(),
                selection: Some(consumer_selection(&module_hash, 1)),
                history_incarnation,
                leases: leases_p1[8..].to_vec(),
            },
            &consumer,
        ),
    )
    .await?;
    if !ans_3
        .acknowledgements
        .iter()
        .all(|a| a.result == v1::EventConsumerMutationResult::Applied as i32)
    {
        return Err(failure(
            "remaining 8 leases on partition 1 did not apply cleanly after refused attempts",
        ));
    }
    let frames_after_7 = active_extent_frames(&database.database)?;
    let delta_7 = &frames_after_7[before_7..];
    if delta_7.len() != 1
        || delta_7[0].kind != KIND_EVENT_CONSUMER_TRANSITION
        || delta_7[0].audit_count != 2
        || delta_7[0].transition_count != 1
        || delta_7[0].command_count != 0
        || delta_7[0].covered_admin != delta_7[0].predecessor_admin + 2
    {
        return Err(failure(format!(
            "applied batch 3 must write 1 EventConsumerTransition frame (audit_count=2); \
             observed: {delta_7:?}"
        )));
    }

    drop(ack_client);
    let (stdout, stderr) = daemon.shutdown()?;
    let all_lines: Vec<String> = stdout.into_iter().chain(stderr).collect();
    let census = frame_census(&all_lines)?;
    let lane_syncs = census.get("lane_syncs").copied().unwrap_or(u64::MAX);
    if lane_syncs != 6 {
        return Err(failure(format!(
            "expected 6 group syncs across 7 acknowledgement RPCs (0 for reused request_id, \
             1 each for the other 6), observed lane_syncs={lane_syncs} in census {census:?}"
        )));
    }

    // Verify materialized receipts match the six single-frame commits and carry
    // zero extra rows or receipts for the reused-request_id conflict attempt.
    let ports = open_operational(&database)?;
    let snap = ports.published_changelog_snapshot_v3()?;
    let mut receipts = snap.changelog_receipts_v3(baseline_tail.0, baseline_tail.1)?;
    let mut observed_receipts = Vec::new();
    while let Some(receipt) = receipts.next_receipt()? {
        if matches!(
            receipt.attribution(),
            A::EventConsumerTransition | A::JournaledServiceAudit
        ) {
            let mut phases = Vec::new();
            for m in receipt.mutations() {
                if m.namespace().as_v1() == Some(N::Audit) {
                    let bytes = m.value().ok_or_else(|| failure("audit value"))?;
                    let rec = decode_service_audit_record(bytes)?.value().clone();
                    phases.push((*rec.request_id().as_bytes(), rec.phase()));
                }
            }
            observed_receipts.push((receipt.attribution(), phases));
        }
    }
    let expected_receipts = vec![
        (
            A::EventConsumerTransition,
            vec![
                (req_1, ServiceAuditPhaseV1::Started),
                (req_1, ServiceAuditPhaseV1::Succeeded),
            ],
        ),
        (
            A::EventConsumerTransition,
            vec![
                (req_2, ServiceAuditPhaseV1::Started),
                (req_2, ServiceAuditPhaseV1::Succeeded),
            ],
        ),
        (
            A::JournaledServiceAudit,
            vec![
                (req_noop, ServiceAuditPhaseV1::Started),
                (req_noop, ServiceAuditPhaseV1::Succeeded),
            ],
        ),
        (
            A::JournaledServiceAudit,
            vec![
                (req_invalid, ServiceAuditPhaseV1::Started),
                (req_invalid, ServiceAuditPhaseV1::Failed),
            ],
        ),
        (
            A::JournaledServiceAudit,
            vec![(req_denied, ServiceAuditPhaseV1::Denied)],
        ),
        (
            A::EventConsumerTransition,
            vec![
                (req_3, ServiceAuditPhaseV1::Started),
                (req_3, ServiceAuditPhaseV1::Succeeded),
            ],
        ),
    ];
    if observed_receipts != expected_receipts {
        return Err(failure(format!(
            "unexpected receipts after materialization:\nobserved={observed_receipts:?}\n\
             expected={expected_receipts:?}"
        )));
    }

    Ok(())
}

fn preseed_budget(writer: u64) -> CreateBudget {
    CreateBudget {
        idempotency_key: format!("keep-up-preseed-budget-{writer}"),
        organization_id: organization(0),
        fiscal_year: 3_000 + i64::try_from(writer).expect("writer index fits i64"),
        approved_amount: Amount::from_minor_units(1_000_000_000)
            .expect("approval fits generated decimal"),
    }
}

fn preseed_allocation(writer: u64, ordinal: u64) -> AllocateBudget {
    let mut matter_id = [0x5a_u8; 16];
    matter_id[..8].copy_from_slice(&writer.to_be_bytes());
    matter_id[8..].copy_from_slice(&ordinal.to_be_bytes());
    AllocateBudget {
        idempotency_key: format!("keep-up-preseed-alloc-{writer}-{ordinal}"),
        organization_id: organization(0),
        fiscal_year: 3_000 + i64::try_from(writer).expect("writer index fits i64"),
        matter_id,
        amount: Amount::from_minor_units(1).expect("one cent fits generated decimal"),
    }
}

async fn preseed_partition_zero(
    address: SocketAddr,
    metadata: CallMetadata,
) -> TestResult<Vec<u64>> {
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for writer in 0..CLIENTS {
        let metadata = metadata.clone();
        let stop = Arc::clone(&stop);
        tasks.push(tokio::spawn(async move {
            let mut client = connect(address).await?;
            let mut commits = Vec::new();
            let mut ordinal = 0_u64;
            while !stop.load(Ordering::Acquire) {
                let response =
                    execute_raw(&mut client, &preseed_allocation(writer, ordinal), &metadata)
                        .await?;
                if response.status
                    != v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    return Err(failure("preseed allocation did not commit"));
                }
                commits.push(response.commit_sequence);
                ordinal += 1;
            }
            Ok::<Vec<u64>, Box<dyn std::error::Error + Send + Sync>>(commits)
        }));
    }
    tokio::time::sleep_until(tokio::time::Instant::now() + PRESEED_DURATION).await;
    stop.store(true, Ordering::Release);
    let mut all = Vec::new();
    for task in tasks {
        all.extend(task.await??);
    }
    all.sort_unstable();
    Ok(all)
}

async fn run_32_unpaced_writers(
    address: SocketAddr,
    metadata: CallMetadata,
    stop: Arc<AtomicBool>,
) -> TestResult<(usize, Vec<u64>)> {
    let mut tasks = Vec::new();
    for client_id in 0..CLIENTS {
        let metadata = metadata.clone();
        let stop = Arc::clone(&stop);
        tasks.push(tokio::spawn(async move {
            let mut client = connect(address).await?;
            let mut connected_at = Instant::now();
            let mut ordinal = 0_u64;
            let mut total = 0_usize;
            let mut partition_zero = Vec::new();
            while !stop.load(Ordering::Acquire) {
                if connected_at.elapsed() >= CONNECTION_LIFETIME {
                    client = connect(address).await?;
                    connected_at = Instant::now();
                }
                let response =
                    execute_raw(&mut client, &allocation_for(client_id, ordinal), &metadata)
                        .await?;
                if response.status
                    != v1::execute_command_response::CompletionStatus::Committed as i32
                {
                    return Err(failure(format!(
                        "writer {client_id} ordinal {ordinal} did not commit"
                    )));
                }
                total += 1;
                if client_id == 0 {
                    partition_zero.push(response.commit_sequence);
                }
                ordinal += 1;
            }
            Ok::<(usize, Vec<u64>), Box<dyn std::error::Error + Send + Sync>>((
                total,
                partition_zero,
            ))
        }));
    }
    let mut total_writes = 0_usize;
    let mut partition_zero = Vec::new();
    for task in tasks {
        let (count, p0) = task.await??;
        total_writes += count;
        partition_zero.extend(p0);
    }
    partition_zero.sort_unstable();
    Ok((total_writes, partition_zero))
}

struct ConsumerMeasurement {
    acknowledged_sequences: Vec<u64>,
    acknowledged_during_load: usize,
    pull_latencies: Vec<Duration>,
    ack_latencies: Vec<Duration>,
    active_pull_and_ack: Duration,
    reached_head_after_stop: Duration,
    timed_out_draining: bool,
}

async fn consume_batches_until_head(
    address: SocketAddr,
    module_hash: Vec<u8>,
    metadata: CallMetadata,
    stop: Arc<AtomicBool>,
    expected_total: Arc<AtomicU64>,
) -> TestResult<ConsumerMeasurement> {
    let mut client = connect(address).await?;
    let mut connected_at = Instant::now();
    let mut acknowledged_sequences = Vec::new();
    let mut acknowledged_during_load: Option<usize> = None;
    let mut stopped_at: Option<Instant> = None;
    let mut pull_latencies = Vec::new();
    let mut ack_latencies = Vec::new();
    let mut active_pull_and_ack = Duration::ZERO;
    let mut progress_cursor = Vec::new();

    loop {
        if stop.load(Ordering::Acquire) {
            let stop_instant = *stopped_at.get_or_insert_with(|| {
                acknowledged_during_load = Some(acknowledged_sequences.len());
                Instant::now()
            });
            let target = expected_total.load(Ordering::Acquire);
            if u64::try_from(acknowledged_sequences.len())? >= target {
                return Ok(ConsumerMeasurement {
                    acknowledged_sequences,
                    acknowledged_during_load: acknowledged_during_load.unwrap_or(0),
                    pull_latencies,
                    ack_latencies,
                    active_pull_and_ack,
                    reached_head_after_stop: stop_instant.elapsed(),
                    timed_out_draining: false,
                });
            }
            if stop_instant.elapsed() > Duration::from_secs(15) {
                return Ok(ConsumerMeasurement {
                    acknowledged_sequences,
                    acknowledged_during_load: acknowledged_during_load.unwrap_or(0),
                    pull_latencies,
                    ack_latencies,
                    active_pull_and_ack,
                    reached_head_after_stop: stop_instant.elapsed(),
                    timed_out_draining: true,
                });
            }
        }
        if connected_at.elapsed() >= CONNECTION_LIFETIME {
            client = connect(address).await?;
            connected_at = Instant::now();
        }
        let pull_started = Instant::now();
        let pulled = rpc(
            "consumer batch pull",
            client.consume_event_stream(
                v1::ConsumeEventStreamRequest {
                    request_id: request_id()?,
                    selection: Some(consumer_selection(&module_hash, 0)),
                    batch_limit: CONSUMER_BATCH,
                    in_flight_limit: CONSUMER_BATCH,
                    lease_seconds: 60,
                    maximum_wait_nanos: 200_000_000,
                    progress_cursor: progress_cursor.clone(),
                },
                &metadata,
            ),
        )
        .await?;
        let pull_elapsed = pull_started.elapsed();
        if let Some(status) = pulled.protected_status.as_ref() {
            progress_cursor.clone_from(&status.progress_cursor);
        }
        if pulled.events.is_empty() {
            continue;
        }
        let history_incarnation = pulled
            .status
            .as_ref()
            .map_or(0, |status| status.history_incarnation);
        let mut leases = Vec::with_capacity(pulled.events.len());
        let mut batch_sequences = Vec::with_capacity(pulled.events.len());
        let mut max_incarnation = history_incarnation;
        for consumed in pulled.events {
            let event = consumed
                .event
                .ok_or_else(|| failure("consumed event missing body"))?;
            max_incarnation = max_incarnation.max(event.history_incarnation);
            let event_id = event
                .event_id
                .ok_or_else(|| failure("consumed event missing id"))?;
            batch_sequences.push(event_id.commit_sequence);
            leases.push(v1::EventLeaseEvidence {
                event_id: Some(event_id),
                lease_token: consumed.lease_token,
            });
        }
        let ack_started = Instant::now();
        let response = rpc(
            "consumer batch acknowledgement",
            client.acknowledge_event_stream(
                v1::AcknowledgeEventStreamRequest {
                    request_id: request_id()?,
                    selection: Some(consumer_selection(&module_hash, 0)),
                    history_incarnation: max_incarnation,
                    leases,
                },
                &metadata,
            ),
        )
        .await?;
        let ack_elapsed = ack_started.elapsed();
        pull_latencies.push(pull_elapsed);
        ack_latencies.push(ack_elapsed);
        active_pull_and_ack += pull_elapsed + ack_elapsed;
        if !response
            .acknowledgements
            .iter()
            .all(|answer| answer.result == v1::EventConsumerMutationResult::Applied as i32)
        {
            return Err(failure(format!(
                "batch acknowledgement did not apply every lease: {:?}",
                response.acknowledgements
            )));
        }
        acknowledged_sequences.extend(batch_sequences);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consumer_acknowledging_each_pull_keeps_up_with_a_partition_under_32_writers()
-> TestResult<()> {
    let mut database = Database::new("ack-keep-up-32-writers", Profile::Standard)?;
    let daemon = database.spawn(None)?;
    let address = daemon.address()?;
    database
        .bootstrap_and_deploy_source(address, STREAMABLE_BUDGET_CONTRACT)
        .await?;
    let root = database.authenticated()?;
    let mut setup_client = connect(address).await?;
    for client_id in 0..CLIENTS {
        let live_budget = execute_raw(&mut setup_client, &budget_for(client_id), &root).await?;
        if live_budget.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure(format!("live budget {client_id} failed")));
        }
        let seed_budget = execute_raw(&mut setup_client, &preseed_budget(client_id), &root).await?;
        if seed_budget.status != v1::execute_command_response::CompletionStatus::Committed as i32 {
            return Err(failure(format!("preseed budget {client_id} failed")));
        }
    }
    let (module_hash, consumer) = consumer_metadata(&database, address).await?;
    drop(setup_client);

    // Pre-seed partition 0 across 32 non-conflicting fiscal years so the
    // serial consumer has > 2x of a 60 s single-partition stream to sustain
    // and drain concurrently while all 32 unpaced writers run for 60 s.
    let preseeded = preseed_partition_zero(address, root.clone()).await?;

    let stop = Arc::new(AtomicBool::new(false));
    let expected_total = Arc::new(AtomicU64::new(u64::MAX));
    let consumer_task = tokio::spawn(consume_batches_until_head(
        address,
        module_hash.clone(),
        consumer.clone(),
        Arc::clone(&stop),
        Arc::clone(&expected_total),
    ));
    let writers_task = tokio::spawn(run_32_unpaced_writers(
        address,
        root.clone(),
        Arc::clone(&stop),
    ));

    let load_started = Instant::now();
    tokio::time::sleep_until(tokio::time::Instant::now() + LOAD_DURATION).await;
    stop.store(true, Ordering::Release);

    let (total_live_writes, live_partition_zero) = writers_task.await??;
    let load_elapsed = load_started.elapsed();

    let mut expected_sequences = preseeded.clone();
    expected_sequences.extend(live_partition_zero.iter().copied());
    expected_sequences.sort_unstable();
    expected_total.store(u64::try_from(expected_sequences.len())?, Ordering::Release);

    let measured = consumer_task.await??;

    // Confirm the durable checkpoint on the server is at partition 0's exact head.
    let mut status_client = connect(address).await?;
    let status = rpc(
        "consumer checkpoint status",
        status_client.get_event_stream_consumer_status(
            v1::GetEventStreamConsumerStatusRequest {
                request_id: request_id()?,
                selection: Some(consumer_selection(&module_hash, 0)),
            },
            &consumer,
        ),
    )
    .await?;
    let checkpoint_head = match status.result {
        Some(v1::get_event_stream_consumer_status_response::Result::Found(found)) => found
            .checkpoint
            .and_then(|cp| cp.position)
            .and_then(|pos| match pos {
                v1::event_consumer_checkpoint::Position::AfterEventId(id) => {
                    Some(id.commit_sequence)
                }
                v1::event_consumer_checkpoint::Position::BeforeFirst(_) => None,
            }),
        other => return Err(failure(format!("unexpected consumer status: {other:?}"))),
    };
    drop(status_client);
    daemon.shutdown()?;

    let mut sorted_pulls = measured.pull_latencies.clone();
    sorted_pulls.sort_unstable();
    let pull_p50 = percentile(&sorted_pulls, 0.50);
    let pull_p99 = percentile(&sorted_pulls, 0.99);

    let mut sorted_latencies = measured.ack_latencies.clone();
    sorted_latencies.sort_unstable();
    let p50 = percentile(&sorted_latencies, 0.50);
    let p99 = percentile(&sorted_latencies, 0.99);
    let max_ack = sorted_latencies.last().copied().unwrap_or(Duration::ZERO);
    let total_ack_seconds: f64 = measured
        .ack_latencies
        .iter()
        .map(Duration::as_secs_f64)
        .sum();

    let cluster_write_rate = total_live_writes as f64 / load_elapsed.as_secs_f64();
    let partition_rate = live_partition_zero.len() as f64 / load_elapsed.as_secs_f64();
    let sustained_wall_rate = measured.acknowledged_during_load as f64 / load_elapsed.as_secs_f64();
    let active_service_rate = if measured.active_pull_and_ack.is_zero() {
        0.0
    } else {
        measured.acknowledged_sequences.len() as f64 / measured.active_pull_and_ack.as_secs_f64()
    };
    let ack_only_rate = if total_ack_seconds == 0.0 {
        0.0
    } else {
        measured.acknowledged_sequences.len() as f64 / total_ack_seconds
    };

    let profile_name = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    eprintln!(
        "acknowledgement-keep-up ({profile_name}): 32 writers committed {total_live_writes} \
         writes in {load_elapsed:?} ({cluster_write_rate:.1} writes/s; partition 0 live \
         {} events at {partition_rate:.1} events/s, preseeded {}); consumer acknowledged {} \
         events in {} batches ({} during 60 s load = {sustained_wall_rate:.1} events/s wall \
         [{:.2}x partition rate], active pull+ack rate {active_service_rate:.1} events/s, \
         ack-only rate {ack_only_rate:.1} events/s); pull latency p50={pull_p50:?} \
         p99={pull_p99:?}; ack latency p50={p50:?} p99={p99:?} \
         max={max_ack:?}; checkpoint reached head {:?} in {:?} after load stopped (timed_out={})",
        live_partition_zero.len(),
        preseeded.len(),
        measured.acknowledged_sequences.len(),
        measured.ack_latencies.len(),
        measured.acknowledged_during_load,
        if partition_rate > 0.0 {
            sustained_wall_rate / partition_rate
        } else {
            0.0
        },
        checkpoint_head,
        measured.reached_head_after_stop,
        measured.timed_out_draining,
    );

    if measured.timed_out_draining || measured.reached_head_after_stop > HEAD_REACHED_WITHIN {
        return Err(failure(format!(
            "consumer failed to reach head within {HEAD_REACHED_WITHIN:?} after load stopped \
             (elapsed {:?}, timed_out={}, acknowledged {} of {}, sustained {sustained_wall_rate:.1} \
             events/s vs partition {partition_rate:.1} events/s)",
            measured.reached_head_after_stop,
            measured.timed_out_draining,
            measured.acknowledged_sequences.len(),
            expected_sequences.len()
        )));
    }

    if measured.acknowledged_sequences != expected_sequences {
        return Err(failure(format!(
            "consumer acknowledged {} events, expected {} in exact partition order",
            measured.acknowledged_sequences.len(),
            expected_sequences.len()
        )));
    }
    if checkpoint_head != expected_sequences.last().copied() {
        return Err(failure(format!(
            "consumer checkpoint {checkpoint_head:?} != partition head {:?}",
            expected_sequences.last()
        )));
    }
    if measured.reached_head_after_stop > HEAD_REACHED_WITHIN {
        return Err(failure(format!(
            "consumer took {:?} after load stopped to reach head (bound {HEAD_REACHED_WITHIN:?})",
            measured.reached_head_after_stop
        )));
    }
    if partition_rate <= 0.0 || sustained_wall_rate < 2.0 * partition_rate {
        return Err(failure(format!(
            "consumer sustained {sustained_wall_rate:.1} events/s during 60 s load, below 2x \
             partition 0's {partition_rate:.1} events/s"
        )));
    }

    // Verify every applied batch acknowledgement committed as a fused
    // EventConsumerTransition receipt carrying Started and Succeeded, with
    // zero separate AcknowledgeEventStream audit receipts.
    let ports = open_operational(&database)?;
    let snap = ports.published_changelog_snapshot_v3()?;
    let anchor = snap.authoritative_state_v3()?.history();
    let mut receipts = snap.changelog_receipts_v3(anchor.lineage(), anchor.minimum_resume())?;
    let mut fused_ack_receipts = 0_usize;
    let mut standalone_ack_audit_receipts = 0_usize;
    while let Some(receipt) = receipts.next_receipt()? {
        match receipt.attribution() {
            A::EventConsumerTransition => {
                let audit_puts = receipt
                    .mutations()
                    .iter()
                    .filter(|m| m.namespace().as_v1() == Some(N::Audit))
                    .count();
                if audit_puts == 2 {
                    fused_ack_receipts += 1;
                }
            }
            A::JournaledServiceAudit | A::DirectApplicationOrServiceAuditGroup => {
                let has_ack_audit = receipt.mutations().iter().any(|m| {
                    m.namespace().as_v1() == Some(N::Audit)
                        && m.value()
                            .and_then(|v| decode_service_audit_record(v).ok())
                            .is_some_and(|rec| {
                                rec.value().operation()
                                    == ServiceOperationV1::AcknowledgeEventStream
                            })
                });
                if has_ack_audit {
                    standalone_ack_audit_receipts += 1;
                }
            }
            _ => {}
        }
    }
    if fused_ack_receipts != measured.ack_latencies.len() || standalone_ack_audit_receipts != 0 {
        return Err(failure(format!(
            "expected {} fused EventConsumerTransition receipts and 0 standalone \
             AcknowledgeEventStream audit receipts, found fused={fused_ack_receipts}, \
             standalone={standalone_ack_audit_receipts}",
            measured.ack_latencies.len()
        )));
    }

    Ok(())
}
