// req: RAP-006, RAP-007, FTS-007
//! Real-daemon proofs for `ADR-0437` (`WP-1035`) under production durability
//! (`CoordinatorDurability::Group`):
//! 1. `protected_text_rebuild_ignores_hidden_uncheckpointed_write_volume` (`OBL-0437-1`):
//!    under a tight free `ProviderBudget` window strictly smaller than a burst of
//!    recent uncheckpointed hidden writes, a protected tokenized text-index
//!    rebuild over a caller's visible rows produces the exact same `Found` answer
//!    with and without the hidden write burst, never tripping `Capacity` or
//!    `QueryUnavailable`.
//! 2. `idle_provider_slot_releases_uncheckpointed_overlay_after_selection` (`OBL-0437-3`):
//!    once a provider slot finishes rebuilding over an uncheckpointed overlay and
//!    becomes idle, its retained resume pin drops the composite read view and
//!    snapshot-ownership charge to zero while preserving V3 delta catch-up.

use std::collections::BTreeMap;
use std::io::{Read as _, Write as _};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationUuid, ApplicationValue, NamedQuery,
    QueryOptions,
};
use riffdb_types::exact_provider_budget_v1::{EXACT_PROVIDER_BUDGET_BYTES, Reservation};

use super::{
    CALLER_C, Harness, LIFECYCLE_PROBE_ENV, OTHER_PRINCIPAL, TestResult, one_attempt, org_uuid,
    three_attempts,
};

const HIDDEN_VOLUME_BOOT: &str = "wp1035-hidden-volume";
const IDLE_RELEASE_BOOT: &str = "wp1035-idle-release";
const SELECTION_SOCKET: &str = "wp1035-selected.sock";
const FULL_READ_SOCKET: &str = "wp1035-full-read.sock";
const SNAPSHOT_PROBE_SOCKET: &str = "wp1035-snapshot-bytes.sock";

fn boot_dir_contains(needle: &str) -> Option<PathBuf> {
    let lifecycle = PathBuf::from(std::env::var_os(LIFECYCLE_PROBE_ENV)?);
    let dir = lifecycle.parent()?.to_path_buf();
    dir.file_name()?
        .to_string_lossy()
        .contains(needle)
        .then_some(dir)
}

fn notify_socket(path: &Path, byte: u8) {
    if let Ok(mut stream) = StdUnixStream::connect(path) {
        let _ = stream.write_all(&[byte]);
    }
}

pub(super) fn install_child_wp1035_probes() -> TestResult<Option<Option<Reservation>>> {
    if let Some(dir) = boot_dir_contains(HIDDEN_VOLUME_BOOT) {
        let selected = dir.join(SELECTION_SOCKET);
        assert!(riffdb_server::test_fixtures::install_exact_provider_probe(
            move |point, _, _| {
                if point == riffdb_server::test_fixtures::ExactProviderTestPoint::AfterSelection {
                    notify_socket(&selected, b'S');
                }
            }
        ));
        // Reserve all but 48 MiB of `ProviderBudget` before daemon startup:
        // sized for daemon registry metadata (8 MiB) + one protected rebuild
        // with relationship-policy index scan scratch (~40.3 MiB peak), while
        // strictly smaller than the ~80-100 MiB of uncheckpointed overlay +
        // V3 changelog suffix created by the 512 x 64 KiB hidden write burst
        // (~120 MiB combined peak before ADR-0437).
        let held = riffdb_server::test_fixtures::reserve_exact_provider_fixture_work(
            EXACT_PROVIDER_BUDGET_BYTES - 48 * 1024 * 1024,
        )
        .map_err(|_| "failed to reserve fixture provider work for wp1035")?;
        return Ok(Some(Some(held)));
    }
    if let Some(dir) = boot_dir_contains(IDLE_RELEASE_BOOT) {
        let selected = dir.join(SELECTION_SOCKET);
        let full_read = dir.join(FULL_READ_SOCKET);
        let probe_sock = dir.join(SNAPSHOT_PROBE_SOCKET);
        let _ = std::fs::remove_file(&probe_sock);
        let probe_listener = StdUnixListener::bind(&probe_sock)?;
        std::thread::spawn(move || {
            for stream in probe_listener.incoming() {
                let Ok(mut stream) = stream else {
                    break;
                };
                let mut req = [0_u8; 1];
                let _ = stream.read(&mut req);
                let used =
                    riffdb_server::test_fixtures::exact_provider_snapshot_budget_used_bytes()
                        .unwrap_or(u64::MAX);
                let _ = stream.write_all(&used.to_le_bytes());
            }
        });
        let peak_snapshot_bytes = Arc::new(AtomicU64::new(0));
        let peak_for_policy = Arc::clone(&peak_snapshot_bytes);
        assert!(
            riffdb_server::test_fixtures::install_exact_provider_policy_read_probe(move |_, _| {
                if let Ok(used) =
                    riffdb_server::test_fixtures::exact_provider_snapshot_budget_used_bytes()
                {
                    peak_for_policy.fetch_max(used, Ordering::AcqRel);
                }
                None
            })
        );
        assert!(riffdb_server::test_fixtures::install_exact_provider_probe(
            move |point, _, _| match point {
                riffdb_server::test_fixtures::ExactProviderTestPoint::FullPartitionRead => {
                    notify_socket(&full_read, b'R');
                }
                riffdb_server::test_fixtures::ExactProviderTestPoint::AfterSelection => {
                    let peak = peak_snapshot_bytes.swap(0, Ordering::AcqRel);
                    let after =
                        riffdb_server::test_fixtures::exact_provider_snapshot_budget_used_bytes()
                            .unwrap_or(u64::MAX);
                    if let Ok(mut stream) = StdUnixStream::connect(&selected) {
                        let mut payload = [0_u8; 16];
                        payload[..8].copy_from_slice(&peak.to_le_bytes());
                        payload[8..16].copy_from_slice(&after.to_le_bytes());
                        let _ = stream.write_all(&payload);
                    }
                }
                _ => {}
            }
        ));
        return Ok(Some(None));
    }
    Ok(None)
}

async fn query_until_selected(
    h: &mut Harness,
    selections: &tokio::net::UnixListener,
    query: &NamedQuery,
    caller: &riffdb_client_rust::CallMetadata,
) -> TestResult<riffdb_client_rust::NamedQueryResult> {
    for _ in 0..32 {
        match h.stable.execute_named_query(query.clone(), caller).await {
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                }) =>
            {
                tokio::time::timeout(Duration::from_secs(15), selections.accept())
                    .await
                    .map_err(
                        |_| "no provider selection within 15s (rebuild stalled or starved)",
                    )??;
            }
            other => return Ok(other?),
        }
    }
    Err("provider never reached freshness within 32 attempts".into())
}

// req: RAP-006, RAP-007, FTS-007
pub(super) async fn protected_text_rebuild_ignores_hidden_uncheckpointed_write_volume()
-> TestResult<()> {
    let mut h = Harness::boot(HIDDEN_VOLUME_BOOT).await?;
    let selections = tokio::net::UnixListener::bind(h.temp.path.join(SELECTION_SOCKET))?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let caller_uuid = ApplicationUuid::from_text(CALLER_C)?;
    let hidden_uuid = ApplicationUuid::from_text(OTHER_PRINCIPAL)?;

    // Arm A: no hidden write burst. Seed caller's visible doc in org 340 and search.
    let seed_visible = |org_tag: u16, req_prefix: &str, row_id: u64| {
        ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("{req_prefix}-{org_tag}-{row_id}")),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(caller_uuid.clone()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String("visible needle".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String("x".to_owned()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List(vec![ApplicationValue::U64(row_id)]),
                ),
            ]),
        )
    };

    let head_a = h
        .stable
        .execute_command(
            seed_visible(340, "wp1035-vis", 10_000)?,
            three_attempts(),
            &caller,
        )
        .await?
        .commit_sequence
        .ok_or("missing head_a")?;

    let query_module_hash = h.query_module_hash;
    let make_query = |org_tag: u16, head| -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Active,
            "SearchPayloadDocs".to_owned(),
            Some(query_module_hash),
            BTreeMap::from([
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                (
                    "needle".to_owned(),
                    ApplicationValue::String("needle".to_owned()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(5)),
            ]),
            None,
        )?
        .with_options(
            QueryOptions::new()
                .read_after_commit(head)
                .with_maximum_attempts(one_attempt()),
        )?)
    };

    let res_a = query_until_selected(&mut h, &selections, &make_query(340, head_a)?, &caller)
        .await
        .map_err(|err| format!("arm A (no hidden write burst) failed: {err}"))?;

    // Arm B: write a large burst of 512 x 64 KiB hidden rows (~32 MiB raw entity
    // payloads -> ~70-100 MiB uncheckpointed overlay + V3 changelog suffix) in an
    // unrelated org (342) and in org 341, then seed caller's visible doc in org 341
    // and immediately run the protected text search.
    let large_payload = "h".repeat(65_536);
    for start in (0..512_u64).step_by(8) {
        let target_org = if start < 256 { 342 } else { 341 };
        let cmd = ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("wp1035-hidden-{start}")),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(target_org)),
                ),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(hidden_uuid.clone()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String("hidden needle".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String(large_payload.clone()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List(
                        (start..(start + 8)).map(ApplicationValue::U64).collect(),
                    ),
                ),
            ]),
        )?;
        h.stable
            .execute_command(cmd, three_attempts(), &writer)
            .await?;
    }

    let head_b = h
        .stable
        .execute_command(
            seed_visible(341, "wp1035-vis", 10_000)?,
            three_attempts(),
            &caller,
        )
        .await?
        .commit_sequence
        .ok_or("missing head_b")?;

    let res_b = query_until_selected(&mut h, &selections, &make_query(341, head_b)?, &caller)
        .await
        .map_err(|err| {
            let stderr = riffdb_testkit_server::process::stderr_log_tail(
                &h.temp.path.join("daemon.stderr"),
                20,
            );
            format!("arm B (after hidden uncheckpointed write burst) failed: {err}\n{stderr}")
        })?;

    let rows_a = res_a
        .fields
        .get("items")
        .ok_or("missing items A")?
        .records
        .clone();
    let rows_b = res_b
        .fields
        .get("items")
        .ok_or("missing items B")?
        .records
        .clone();
    if rows_a.len() != 1
        || rows_b.len() != 1
        || rows_a[0].fields.get("row_id") != Some(&ApplicationValue::U64(10_000))
        || rows_b[0].fields.get("row_id") != Some(&ApplicationValue::U64(10_000))
        || rows_a[0].fields.get("title") != rows_b[0].fields.get("title")
        || res_a.next_cursor.is_some()
        || res_b.next_cursor.is_some()
    {
        return Err(format!(
            "protected rebuild answer diverged with hidden write volume: A={res_a:?} B={res_b:?}"
        )
        .into());
    }

    h.shutdown().await?;
    Ok(())
}

async fn accept_selection_telemetry(
    selections: &tokio::net::UnixListener,
) -> TestResult<(u64, u64)> {
    use tokio::io::AsyncReadExt as _;
    let (mut stream, _) = tokio::time::timeout(Duration::from_secs(15), selections.accept())
        .await
        .map_err(|_| "no provider selection within 15s")??;
    let mut payload = [0_u8; 16];
    stream.read_exact(&mut payload).await?;
    let peak = u64::from_le_bytes(payload[..8].try_into().map_err(|_| "peak bytes")?);
    let after = u64::from_le_bytes(payload[8..16].try_into().map_err(|_| "after bytes")?);
    Ok((peak, after))
}

async fn query_until_selected_with_telemetry(
    h: &mut Harness,
    selections: &tokio::net::UnixListener,
    query: &NamedQuery,
    caller: &riffdb_client_rust::CallMetadata,
) -> TestResult<(riffdb_client_rust::NamedQueryResult, (u64, u64))> {
    let mut telemetry = None;
    for _ in 0..32 {
        match h.stable.execute_named_query(query.clone(), caller).await {
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                }) =>
            {
                telemetry = Some(accept_selection_telemetry(selections).await?);
            }
            other => {
                let result = other?;
                let telemetry = match telemetry {
                    Some(t) => t,
                    None => accept_selection_telemetry(selections).await?,
                };
                return Ok((result, telemetry));
            }
        }
    }
    Err("provider never reached freshness within 32 attempts".into())
}

// req: RAP-006, RAP-007, FTS-007
pub(super) async fn idle_provider_slot_releases_uncheckpointed_overlay_after_selection()
-> TestResult<()> {
    // Strip the unrelated history projection `PublicTotals` so `source_worker`
    // does not trigger an off-lease barrier checkpoint mid-burst while this
    // test intentionally builds an uncheckpointed >40 MiB overlay.
    let contract = super::CONTRACT_SOURCE.replace(
        "  projection PublicTotals {\n    source event PublicRecorded\n    key (org_id)\n    measure total = sum(amount)\n    frontier transactionally_ordered\n  }\n",
        "",
    );
    assert_ne!(
        contract,
        super::CONTRACT_SOURCE,
        "expected PublicTotals block to be removed from idle-release test contract"
    );
    let mut h =
        Harness::boot_with_contract(IDLE_RELEASE_BOOT, super::RPC_TIMEOUT, contract, false).await?;
    let selections = tokio::net::UnixListener::bind(h.temp.path.join(SELECTION_SOCKET))?;
    let full_reads = tokio::net::UnixListener::bind(h.temp.path.join(FULL_READ_SOCKET))?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let caller_uuid = ApplicationUuid::from_text(CALLER_C)?;
    let hidden_uuid = ApplicationUuid::from_text(OTHER_PRINCIPAL)?;

    // Build an uncheckpointed write burst (256 x 64 KiB = 16 MiB raw -> > 30 MiB
    // overlay + V3 changelog suffix + 16 MiB redb caches) before rebuilding org 345.
    let large_payload = "o".repeat(65_536);
    for start in (0..256_u64).step_by(8) {
        let cmd = ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("wp1035-idle-hidden-{start}")),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(346))),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(hidden_uuid.clone()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String("hidden overlay".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String(large_payload.clone()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List(
                        (start..(start + 8)).map(ApplicationValue::U64).collect(),
                    ),
                ),
            ]),
        )?;
        h.stable
            .execute_command(cmd, three_attempts(), &writer)
            .await?;
    }

    let seed_visible = |org_tag: u16, req_key: &str, row_id: u64| {
        ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(req_key.to_owned()),
                ),
                (
                    "org_id".to_owned(),
                    ApplicationValue::Uuid(org_uuid(org_tag)),
                ),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(caller_uuid.clone()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String("idle release needle".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String("x".to_owned()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List(vec![ApplicationValue::U64(row_id)]),
                ),
            ]),
        )
    };

    let head_1 = h
        .stable
        .execute_command(
            seed_visible(345, "wp1035-idle-vis-1", 10_000)?,
            three_attempts(),
            &caller,
        )
        .await?
        .commit_sequence
        .ok_or("missing head_1")?;

    let query_module_hash = h.query_module_hash;
    let make_query = |head| -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Active,
            "SearchPayloadDocs".to_owned(),
            Some(query_module_hash),
            BTreeMap::from([
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(345))),
                (
                    "needle".to_owned(),
                    ApplicationValue::String("needle".to_owned()),
                ),
                ("limit".to_owned(), ApplicationValue::U64(5)),
            ]),
            None,
        )?
        .with_options(
            QueryOptions::new()
                .read_after_commit(head)
                .with_maximum_attempts(one_attempt()),
        )?)
    };

    let (res_1, (peak_1, after_1)) =
        query_until_selected_with_telemetry(&mut h, &selections, &make_query(head_1)?, &caller)
            .await?;
    // Drain the initial FullPartitionRead signal.
    let _ = tokio::time::timeout(Duration::from_secs(5), full_reads.accept())
        .await
        .map_err(|_| "missing initial FullPartitionRead signal")??;

    // 1. During the rebuild, snapshot_budget admitted the live engine caches
    //    (~16 MiB) + uncheckpointed overlay + V3 changelog suffix (> 40 MiB).
    //    Immediately at `AfterSelection`, the slot detached its resume pin so
    //    its own `ProviderSnapshotOwnership` capsule is already released
    //    (`after_1 < peak_1`).
    if peak_1 <= 40 * 1024 * 1024 {
        return Err(format!(
            "expected live uncheckpointed overlay + caches > 40 MiB during rebuild, observed {peak_1} bytes"
        )
        .into());
    }
    if after_1 >= peak_1 {
        return Err(format!(
            "expected detached resume pin to drop snapshot ownership below rebuild peak ({peak_1}), got {after_1}"
        )
        .into());
    }
    let rows_1 = &res_1.fields.get("items").ok_or("missing items 1")?.records;
    if rows_1.len() != 1 || rows_1[0].fields.get("row_id") != Some(&ApplicationValue::U64(10_000)) {
        return Err(format!("unexpected initial rows: {rows_1:?}").into());
    }

    // 2. Push the store's uncheckpointed overlay past the 32 MiB scheduled
    //    checkpoint threshold (`JOURNAL_CHECKPOINT_START_OVERLAY_BYTES`) with
    //    unrelated writes in org 346 while Slot 1 stays idle at `head_1`.
    //    Once the background checkpoint rotates and retires the old composite
    //    view, `snapshot_budget` must drop by at least the full 16 MiB raw
    //    overlay written in step 1 (leaving only live store engine caches and
    //    live journal suffix) — proving the idle slot detached its composite
    //    read view rather than pinning the retired overlay in RAM.
    for start in (256..640_u64).step_by(8) {
        let cmd = ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("wp1035-idle-hidden-{start}")),
                ),
                ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(346))),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(hidden_uuid.clone()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String("hidden overlay".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String(large_payload.clone()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List(
                        (start..(start + 8)).map(ApplicationValue::U64).collect(),
                    ),
                ),
            ]),
        )?;
        h.stable
            .execute_command(cmd, three_attempts(), &writer)
            .await?;
    }

    let probe_path = h.temp.path.join(SNAPSHOT_PROBE_SOCKET);
    let query_snapshot_used = || -> TestResult<u64> {
        let mut stream = StdUnixStream::connect(&probe_path)?;
        stream.write_all(&[1])?;
        let mut buf = [0_u8; 8];
        stream.read_exact(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut after_checkpoint = query_snapshot_used()?;
    while peak_1.saturating_sub(after_checkpoint) < 16 * 1024 * 1024 {
        if Instant::now() > deadline {
            return Err(format!(
                "idle provider slot still pinned retired uncheckpointed overlay after checkpoint: snapshot_budget used={after_checkpoint} bytes (peak_1={peak_1}, released={})",
                peak_1.saturating_sub(after_checkpoint)
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        after_checkpoint = query_snapshot_used()?;
    }

    // 3. Write one more unrelated commit to org 346 and query org 345 at the
    //    new head. Note: `partition_unchanged_since_pin` inspects up to 64
    //    receipts; since step 2 wrote 48 batches (48 receipts < 64) + 1 = 49
    //    receipts, the detached resume pin STILL proves org 345 unchanged via
    //    V3 delta inspection without triggering a full partition rebuild!
    let head_unrelated = h
        .stable
        .execute_command(
            seed_visible(346, "wp1035-idle-unrelated", 10_999)?,
            three_attempts(),
            &caller,
        )
        .await?
        .commit_sequence
        .ok_or("missing head_unrelated")?;
    let mut res_unrelated = None;
    for _ in 0..32 {
        match h
            .stable
            .execute_named_query(make_query(head_unrelated)?, &caller)
            .await
        {
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                }) =>
            {
                if tokio::time::timeout(Duration::from_millis(25), full_reads.accept())
                    .await
                    .is_ok()
                {
                    return Err(
                        "detached resume pin failed V3 delta inspection and triggered a full rebuild on an unrelated commit"
                            .into(),
                    );
                }
            }
            other => {
                res_unrelated = Some(other?);
                break;
            }
        }
    }
    let res_unrelated =
        res_unrelated.ok_or("slot never advanced freshness over unrelated commit")?;
    if tokio::time::timeout(Duration::from_millis(50), full_reads.accept())
        .await
        .is_ok()
    {
        return Err("unexpected FullPartitionRead on unrelated commit".into());
    }
    let rows_unrelated = &res_unrelated
        .fields
        .get("items")
        .ok_or("missing items unrelated")?
        .records;
    if rows_unrelated.len() != 1
        || rows_unrelated[0].fields.get("row_id") != Some(&ApplicationValue::U64(10_000))
    {
        return Err(format!("unexpected rows after unrelated commit: {rows_unrelated:?}").into());
    }

    // 4. Write a second visible row to org 345 -> slot rebuilds cleanly, returns
    //    both [10_000, 10_001], and again releases its snapshot-ownership capsule.
    let head_2 = h
        .stable
        .execute_command(
            seed_visible(345, "wp1035-idle-vis-2", 10_001)?,
            three_attempts(),
            &caller,
        )
        .await?
        .commit_sequence
        .ok_or("missing head_2")?;
    let (res_2, (peak_2, after_2)) =
        query_until_selected_with_telemetry(&mut h, &selections, &make_query(head_2)?, &caller)
            .await?;
    if after_2 >= peak_2 {
        return Err(format!(
            "idle provider slot did not drop snapshot capsule after second selection (peak={peak_2}, after={after_2})"
        )
        .into());
    }
    let rows_2 = &res_2.fields.get("items").ok_or("missing items 2")?.records;
    let mut ids: Vec<u64> = rows_2
        .iter()
        .filter_map(|r| match r.fields.get("row_id") {
            Some(ApplicationValue::U64(v)) => Some(*v),
            _ => None,
        })
        .collect();
    ids.sort_unstable();
    if ids != vec![10_000, 10_001] {
        return Err(
            format!("expected [10000, 10001] after second visible write, got {ids:?}").into(),
        );
    }

    h.shutdown().await?;
    Ok(())
}
