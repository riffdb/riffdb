// req: FTS-007
//! Real-daemon regressions for `WP-1033` under production durability
//! (`CoordinatorDurability::Group`):
//! 1. `tokenized_over_budget_partition_answers_query_unavailable_in_bounded_attempts`:
//!    a tokenized text index partition whose own row reservations exceed the whole
//!    `ProviderBudget` refuses with `QueryUnavailable` in bounded attempts rather
//!    than retrying as `FreshnessUnsatisfied` forever (`FTS-007`).
//! 2. `tokenized_transient_budget_pressure_completes_after_release`:
//!    a rebuild refused only while other provider work holds budget stays retryable
//!    with bounded backoff and completes once that other work releases its budget.
//! 3. `protected_text_visible_cutoff_stops_at_exact_boundary`:
//!    the `WP-1026` protected text visible-cutoff boundary regression at
//!    `MAX_PROJECTED_POLICY_CANDIDATES_V1` (100,000 visible rows + excess visible
//!    row + trailing hidden rows), verifying page-cap enforcement never probes
//!    hidden rows past the cutoff.
//! 4. `protected_text_relationship_transient_budget_contention_repro`:
//!    deterministic reproduction of the `RDB-QUERY-0102 QueryUnavailable` observed
//!    in `protected_text_relationship_ignores_unrelated_cover` under load, proving
//!    it is transient concurrent `ProviderBudget` contention during policy-read
//!    budget pressure rather than permanent unavailability caused by unrelated
//!    hidden cover.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read as _, Write as _};
use std::os::unix::net::{UnixListener as StdUnixListener, UnixStream as StdUnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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

const OVER_BUDGET_BOOT: &str = "wp1033-over-budget";
const TRANSIENT_PRESSURE_BOOT: &str = "wp1033-transient-pressure";
const VISIBLE_CUTOFF_BOOT: &str = "wp1033-visible-cutoff";
const CONTENTION_REPRO_BOOT: &str = "wp1033-contention-repro";

const ATTEMPT_EVENT_SOCKET: &str = "wp1033-attempts.sock";
const PRESSURE_CONTROL_SOCKET: &str = "wp1033-pressure.sock";
const CUTOFF_VIOLATION_FILE: &str = "wp1033-cutoff-violation.txt";
const CUTOFF_WITNESS_FILE: &str = "wp1033-cutoff-witness.txt";
const CONTENTION_PAUSED_SOCKET: &str = "wp1033-paused.sock";
const CONTENTION_RELEASE_SOCKET: &str = "wp1033-release.sock";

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

/// Installs child-process fixture probes for `WP-1033` proofs when booted under
/// one of the `wp1033-*` harness directories. Returns `Ok(Some(work))` if a
/// `WP-1033` probe owns this child boot (returning any baseline `Reservation`
/// for `main` to hold cleanly without leaking) so the default
/// `reserve_fixture_provider_work` hook does not collide on `OnceLock` probes.
pub(super) fn install_child_wp1033_probes() -> TestResult<Option<Option<Reservation>>> {
    if let Some(dir) = boot_dir_contains(OVER_BUDGET_BOOT) {
        let event_sock = dir.join(ATTEMPT_EVENT_SOCKET);
        assert!(riffdb_server::test_fixtures::install_exact_provider_probe(
            move |point, _, _| match point {
                riffdb_server::test_fixtures::ExactProviderTestPoint::FullPartitionRead => {
                    notify_socket(&event_sock, b'R');
                }
                riffdb_server::test_fixtures::ExactProviderTestPoint::AfterSelection => {
                    notify_socket(&event_sock, b'S');
                }
                _ => {}
            }
        ));
        return Ok(Some(None));
    }

    if let Some(dir) = boot_dir_contains(TRANSIENT_PRESSURE_BOOT) {
        let event_sock = dir.join(ATTEMPT_EVENT_SOCKET);
        let control_sock = dir.join(PRESSURE_CONTROL_SOCKET);
        // Reserve all but 24 MiB of the shared provider budget before starting
        // the daemon (enough for baseline frontier/snapshot work, but too
        // small for the 240 x 64 KiB partition's row and rebuild reservations),
        // then release it when the test connects to `control_sock`.
        let held: Reservation = riffdb_server::test_fixtures::reserve_exact_provider_fixture_work(
            EXACT_PROVIDER_BUDGET_BYTES - 24 * 1024 * 1024,
        )
        .map_err(|_| "failed to reserve transient fixture provider work")?;
        let _ = fs::remove_file(&control_sock);
        let listener = StdUnixListener::bind(&control_sock)?;
        std::thread::spawn(move || {
            let mut held = Some(held);
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0_u8; 1];
                let _ = stream.read(&mut buf);
                drop(held.take());
                let _ = stream.write_all(b"K");
            }
        });
        let last_read = Arc::new(std::sync::Mutex::new(None::<Instant>));
        assert!(riffdb_server::test_fixtures::install_exact_provider_probe(
            move |point, _, _| match point {
                riffdb_server::test_fixtures::ExactProviderTestPoint::FullPartitionRead => {
                    let now = Instant::now();
                    let byte = if let Ok(mut prev) = last_read.lock() {
                        let b = match *prev {
                            None => b'1',
                            Some(t) if now.duration_since(t) >= Duration::from_millis(20) => b'B',
                            Some(_) => b'F',
                        };
                        *prev = Some(now);
                        b
                    } else {
                        b'F'
                    };
                    notify_socket(&event_sock, byte);
                }
                riffdb_server::test_fixtures::ExactProviderTestPoint::AfterSelection => {
                    notify_socket(&event_sock, b'S');
                }
                _ => {}
            }
        ));
        return Ok(Some(None));
    }

    if let Some(dir) = boot_dir_contains(VISIBLE_CUTOFF_BOOT) {
        let violation_file = dir.join(CUTOFF_VIOLATION_FILE);
        let witness_file = dir.join(CUTOFF_WITNESS_FILE);
        let event_sock = dir.join(ATTEMPT_EVENT_SOCKET);
        // Trailing hidden rows in this test have `row_id >= 100_001` (encoded in
        // big-endian u64 at the final 8 bytes of the entity key). Any policy
        // probe of a row >= 100_001 means the page cap failed to stop at the
        // 100,001st visible row (`row_id == 100_000`)!
        let recorded = Arc::new(AtomicBool::new(false));
        let witnessed = Arc::new(AtomicBool::new(false));
        assert!(riffdb_storage_redb::install_entity_materialization_probe(
            move |target, projection| {
                let key_bytes = target.key().as_bytes();
                if key_bytes.len() < 8 {
                    return;
                }
                let mut tail = [0_u8; 8];
                tail.copy_from_slice(&key_bytes[key_bytes.len() - 8..]);
                let row_id = u64::from_be_bytes(tail);
                if row_id >= 100_001 && !recorded.swap(true, Ordering::AcqRel) {
                    let kind = if projection.is_some() {
                        "policy-probe"
                    } else {
                        "full-read"
                    };
                    let _ = fs::write(
                        &violation_file,
                        format!("probed hidden row_id={row_id} past visible cutoff via {kind}"),
                    );
                } else if row_id == 100_000 {
                    if projection.is_some() {
                        if !witnessed.swap(true, Ordering::AcqRel) {
                            let _ = fs::write(&witness_file, "probed row_id=100000");
                        }
                    } else if !recorded.swap(true, Ordering::AcqRel) {
                        let _ = fs::write(
                            &violation_file,
                            "fully materialized excess visible row_id=100000 instead of refusing before load",
                        );
                    }
                }
            }
        ));
        assert!(riffdb_server::test_fixtures::install_exact_provider_probe(
            move |point, _, _| match point {
                riffdb_server::test_fixtures::ExactProviderTestPoint::FullPartitionRead => {
                    notify_socket(&event_sock, b'R');
                }
                riffdb_server::test_fixtures::ExactProviderTestPoint::AfterSelection => {
                    notify_socket(&event_sock, b'S');
                }
                _ => {}
            }
        ));
        return Ok(Some(None));
    }

    if let Some(dir) = boot_dir_contains(CONTENTION_REPRO_BOOT) {
        let paused_sock = dir.join(CONTENTION_PAUSED_SOCKET);
        let release_sock = dir.join(CONTENTION_RELEASE_SOCKET);
        let event_sock = dir.join(ATTEMPT_EVENT_SOCKET);
        let _ = fs::remove_file(&release_sock);
        let release_listener = StdUnixListener::bind(&release_sock)?;
        let release_listener = Arc::new(std::sync::Mutex::new(release_listener));
        // Hold the exact same baseline reservation as `reserve_fixture_provider_work`,
        // and on the 3rd policy-read probe call (during Iteration 2's concurrent rebuild
        // of Slot 1), pause while holding the policy-read squeeze until the test releases
        // `release_sock`, then disarm the squeeze so Slot 2's recovery cannot race with
        // an additional Slot 1 rebuild!
        let baseline: Reservation =
            riffdb_server::test_fixtures::reserve_exact_provider_fixture_work(
                EXACT_PROVIDER_BUDGET_BYTES - 128 * 1024 * 1024,
            )
            .map_err(|_| "failed to hold baseline contention work")?;
        let probe_calls = Arc::new(AtomicU64::new(0));
        let squeeze_active = Arc::new(AtomicBool::new(true));
        assert!(
            riffdb_server::test_fixtures::install_exact_provider_policy_read_probe(
                move |budget, page_allowance| {
                    if !squeeze_active.load(Ordering::Acquire) {
                        return None;
                    }
                    let call_no = probe_calls.fetch_add(1, Ordering::AcqRel) + 1;
                    let pressure = budget.observation().ok().and_then(|census| {
                        budget
                            .reserve(
                                EXACT_PROVIDER_BUDGET_BYTES
                                    .saturating_sub(census.fixed_owner_bytes)
                                    .saturating_sub(census.reserved_bytes)
                                    .saturating_sub(census.owned_bytes)
                                    .saturating_sub(
                                        page_allowance
                                            + if page_allowance == 0 {
                                                1024 * 1024
                                            } else {
                                                512 * 1024
                                            },
                                    ),
                            )
                            .ok()
                    });
                    // Iteration 1 uses 2 probe calls (policy_fields + index_range for 1 row).
                    // Pause deterministically on call 3 (Iteration 2's concurrent Slot 1 rebuild)
                    // while holding `pressure`!
                    if call_no == 3 && pressure.is_some() {
                        notify_socket(&paused_sock, b'P');
                        if let Ok(guard) = release_listener.lock()
                            && let Ok((mut conn, _)) = guard.accept()
                        {
                            let mut buf = [0_u8; 1];
                            let _ = conn.read(&mut buf);
                        }
                        squeeze_active.store(false, Ordering::Release);
                    }
                    pressure
                }
            )
        );
        assert!(riffdb_server::test_fixtures::install_exact_provider_probe(
            move |point, _, _| {
                if point == riffdb_server::test_fixtures::ExactProviderTestPoint::AfterSelection {
                    notify_socket(&event_sock, b'S');
                }
            }
        ));
        return Ok(Some(Some(baseline)));
    }

    Ok(None)
}

async fn accept_event_byte(
    listener: &tokio::net::UnixListener,
    timeout: Duration,
) -> TestResult<u8> {
    use tokio::io::AsyncReadExt as _;
    let (mut stream, _) = tokio::time::timeout(timeout, listener.accept())
        .await
        .map_err(|_| format!("timed out waiting for provider event after {timeout:?}"))??;
    let mut byte = [0_u8; 1];
    stream.read_exact(&mut byte).await?;
    Ok(byte[0])
}

// req: FTS-007
pub(super) async fn tokenized_over_budget_partition_answers_query_unavailable_in_bounded_attempts()
-> TestResult<()> {
    let mut h = Harness::boot(OVER_BUDGET_BOOT).await?;
    let events = tokio::net::UnixListener::bind(h.temp.path.join(ATTEMPT_EVENT_SOCKET))?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let org = ApplicationValue::Uuid(org_uuid(301));
    let owner = ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?);
    let payload = "x".repeat(65_536);

    // 2,800 visible rows <= MAX_TOKENIZED_DOCUMENTS_V1 (4,096), each carrying a
    // 64 KiB field so `SourceRowsWork` exceeds the whole 1 GiB `ProviderBudget`
    // (`2,800 * (65,536 * 6 + per_row_overhead) > 1 GiB`).
    let mut head = None;
    for start in (0..2_800_u64).step_by(8) {
        let cmd = ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("over-budget-{start}")),
                ),
                ("org_id".to_owned(), org.clone()),
                ("owner_id".to_owned(), owner.clone()),
                (
                    "title".to_owned(),
                    ApplicationValue::String("needle".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String(payload.clone()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List(
                        (start..(start + 8).min(2_800))
                            .map(ApplicationValue::U64)
                            .collect(),
                    ),
                ),
            ]),
        )?;
        head = h
            .stable
            .execute_command(cmd, three_attempts(), &caller)
            .await?
            .commit_sequence;
    }
    let head = head.ok_or("missing over-budget commit head")?;

    let query = NamedQuery::new(
        ApplicationContract::Active,
        "SearchPayloadDocs".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), org),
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
    )?;

    // First query registers the slot in Building -> FreshnessUnsatisfied.
    let first = h.stable.execute_named_query(query.clone(), &caller).await;
    if !matches!(
        &first,
        Err(err) if err.semantic_error().is_some_and(|e| {
            e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
        })
    ) {
        return Err(format!(
            "expected initial FreshnessUnsatisfied to register slot, got {first:?}"
        )
        .into());
    }

    // The worker must classify whole-budget exhaustion as `Capacity` -> `Unavailable`
    // within a bounded number of attempts (<= 2) rather than retrying forever!
    let mut rebuild_attempts = 0_u32;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if Instant::now() > deadline {
            return Err(format!(
                "over-budget tokenized partition never answered QueryUnavailable (observed {rebuild_attempts} rebuild attempts; still FreshnessUnsatisfied)"
            )
            .into());
        }
        // Drain any pending rebuild-attempt notifications without blocking indefinitely.
        while let Ok(ev) = accept_event_byte(&events, Duration::from_millis(50)).await {
            if ev == b'R' {
                rebuild_attempts += 1;
            }
            if rebuild_attempts > 3 {
                let stderr = riffdb_testkit_server::process::stderr_log_tail(
                    &h.temp.path.join("daemon.stderr"),
                    40,
                );
                return Err(format!(
                    "over-budget partition retried {rebuild_attempts} times instead of refusing in bounded attempts\n{stderr}"
                )
                .into());
            }
        }
        match h.stable.execute_named_query(query.clone(), &caller).await {
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    e.code() == riffdb_errors::ApplicationErrorCode::QueryUnavailable
                }) =>
            {
                if rebuild_attempts > 2 {
                    return Err(format!(
                        "expected QueryUnavailable within <= 2 attempts, observed {rebuild_attempts}"
                    )
                    .into());
                }
                return Ok(());
            }
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                }) =>
            {
                continue;
            }
            other => {
                return Err(format!(
                    "expected FreshnessUnsatisfied then QueryUnavailable for over-budget partition, got {other:?}"
                )
                .into());
            }
        }
    }
}

// req: FTS-007
pub(super) async fn tokenized_transient_budget_pressure_completes_after_release() -> TestResult<()>
{
    let mut h = Harness::boot(TRANSIENT_PRESSURE_BOOT).await?;
    let events = tokio::net::UnixListener::bind(h.temp.path.join(ATTEMPT_EVENT_SOCKET))?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let org = ApplicationValue::Uuid(org_uuid(302));
    let owner = ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?);
    let payload = "x".repeat(65_536);

    // 240 visible rows * 64 KiB payloads + tokenized rebuild reservations fit
    // easily in the 1 GiB whole provider budget, but exceed the 24 MiB left
    // free while the fixture holds unrelated work!
    // Give the first 5 rows `"needle"` (<= `max_results 50`) and the rest `"other"`.
    let mut head = None;
    for start in (0..240_u64).step_by(8) {
        let batch_end = (start + 8).min(240);
        if start == 0 {
            for (sub_start, sub_end, title) in [(0_u64, 5_u64, "needle"), (5_u64, 8_u64, "other")] {
                let cmd = ApplicationCommand::new(
                    "SeedTextPayloadItems",
                    Some(1),
                    BTreeMap::from([
                        (
                            "request_key".to_owned(),
                            ApplicationValue::String(format!("transient-budget-{sub_start}")),
                        ),
                        ("org_id".to_owned(), org.clone()),
                        ("owner_id".to_owned(), owner.clone()),
                        (
                            "title".to_owned(),
                            ApplicationValue::String(title.to_owned()),
                        ),
                        (
                            "payload".to_owned(),
                            ApplicationValue::String(payload.clone()),
                        ),
                        (
                            "row_ids".to_owned(),
                            ApplicationValue::List(
                                (sub_start..sub_end).map(ApplicationValue::U64).collect(),
                            ),
                        ),
                    ]),
                )?;
                head = h
                    .stable
                    .execute_command(cmd, three_attempts(), &caller)
                    .await?
                    .commit_sequence;
            }
            continue;
        }
        let cmd = ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("transient-budget-{start}")),
                ),
                ("org_id".to_owned(), org.clone()),
                ("owner_id".to_owned(), owner.clone()),
                (
                    "title".to_owned(),
                    ApplicationValue::String("other".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String(payload.clone()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List((start..batch_end).map(ApplicationValue::U64).collect()),
                ),
            ]),
        )?;
        head = h
            .stable
            .execute_command(cmd, three_attempts(), &caller)
            .await?
            .commit_sequence;
    }
    let head = head.ok_or("missing transient pressure commit head")?;

    let query = NamedQuery::new(
        ApplicationContract::Active,
        "SearchPayloadDocs".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), org),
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
    )?;

    // Register slot and observe at least two transient rebuild attempts while the
    // unrelated provider work holds budget, verifying daemon-side backoff (`b'B'`,
    // i.e. >= 20ms between consecutive `FullPartitionRead` attempts, not tight
    // polling `b'F'`) AND that the slot stays FreshnessUnsatisfied (NOT permanently
    // QueryUnavailable!).
    let _ = h.stable.execute_named_query(query.clone(), &caller).await;
    let ev1 = accept_event_byte(&events, Duration::from_secs(15)).await?;
    if ev1 != b'1' {
        return Err(format!("expected first FullPartitionRead attempt (b'1'), got {ev1:?}").into());
    }
    let ev2 = accept_event_byte(&events, Duration::from_secs(15)).await?;
    if ev2 != b'B' {
        return Err(format!(
            "worker did not back off between transient rebuild attempts (expected b'B', got {ev2:?})"
        )
        .into());
    }
    let still_building = h.stable.execute_named_query(query.clone(), &caller).await;
    if !matches!(
        &still_building,
        Err(err) if err.semantic_error().is_some_and(|e| {
            e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
        })
    ) {
        return Err(format!(
            "transiently pressured slot must stay FreshnessUnsatisfied, got {still_building:?}"
        )
        .into());
    }

    // Release the unrelated fixture provider work over the control socket.
    let mut ctrl = StdUnixStream::connect(h.temp.path.join(PRESSURE_CONTROL_SOCKET))?;
    ctrl.write_all(b"G")?;
    let mut ack = [0_u8; 1];
    ctrl.read_exact(&mut ack)?;

    // Wait for `AfterSelection` (`b'S'`) once backoff expires and rebuild succeeds!
    loop {
        let ev = accept_event_byte(&events, Duration::from_secs(20)).await?;
        if ev == b'S' {
            break;
        }
    }

    let result = h.stable.execute_named_query(query, &caller).await?;
    let rows = &result
        .fields
        .get("items")
        .ok_or("missing items after transient budget release")?
        .records;
    if rows.len() != 5 {
        return Err(format!(
            "expected 5 matching rows after transient budget release, got {}",
            rows.len()
        )
        .into());
    }
    Ok(())
}

// req: FTS-007
pub(super) async fn protected_text_visible_cutoff_stops_at_exact_boundary() -> TestResult<()> {
    let mut h = Harness::boot(VISIBLE_CUTOFF_BOOT).await?;
    let events = tokio::net::UnixListener::bind(h.temp.path.join(ATTEMPT_EVENT_SOCKET))?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let org = ApplicationValue::Uuid(org_uuid(303));
    let caller_uuid = ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?);
    let other_uuid = ApplicationValue::Uuid(ApplicationUuid::from_text(OTHER_PRINCIPAL)?);

    // Seed 100,001 small visible `Item` rows (`row_id = 0..100_001`) using bulk
    // batches of 1,024 rows each (~98 commits under Group durability).
    let total_visible = 100_001_u64;
    for start in (0..total_visible).step_by(1_024) {
        let end = (start + 1_024).min(total_visible);
        let cmd = ApplicationCommand::new(
            "SeedItemsCompact",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("vis-cut-{start}")),
                ),
                ("org_id".to_owned(), org.clone()),
                ("owner_id".to_owned(), caller_uuid.clone()),
                (
                    "title".to_owned(),
                    ApplicationValue::String("alpha".to_owned()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List((start..end).map(ApplicationValue::U64).collect()),
                ),
            ]),
        )?;
        let _ = h
            .stable
            .execute_command(cmd, three_attempts(), &caller)
            .await?;
    }

    // Seed 10 trailing hidden rows (`row_id = 100_001..100_011`) right after the
    // visible cutoff so any pre-WP-1026 fixed page cap would probe them!
    let hidden_cmd = ApplicationCommand::new(
        "SeedItemsCompact",
        Some(1),
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("vis-cut-hidden-tail".to_owned()),
            ),
            ("org_id".to_owned(), org.clone()),
            ("owner_id".to_owned(), other_uuid),
            (
                "title".to_owned(),
                ApplicationValue::String("alpha".to_owned()),
            ),
            (
                "row_ids".to_owned(),
                ApplicationValue::List((100_001..100_011_u64).map(ApplicationValue::U64).collect()),
            ),
        ]),
    )?;
    let head = h
        .stable
        .execute_command(hidden_cmd, three_attempts(), &writer)
        .await?
        .commit_sequence
        .ok_or("missing visible-cutoff commit head")?;

    let query = NamedQuery::new(
        ApplicationContract::Active,
        "SearchItemsByTitle".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), org),
            (
                "needle".to_owned(),
                ApplicationValue::String("alpha".to_owned()),
            ),
            ("limit".to_owned(), ApplicationValue::U64(5)),
        ]),
        None,
    )?
    .with_options(
        QueryOptions::new()
            .read_after_commit(head)
            .with_maximum_attempts(one_attempt()),
    )?;

    // Register slot -> assert initial query validates inputs cleanly and returns
    // FreshnessUnsatisfied, then worker scans 100,000 visible rows + 1 probe key
    // -> BoundExceeded without probing any trailing hidden row (`100_001..100_011`)
    // or loading row `100_000`'s full record!
    let initial = h.stable.execute_named_query(query.clone(), &caller).await;
    if !matches!(
        &initial,
        Err(err) if err.semantic_error().is_some_and(|e| {
            e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
        })
    ) {
        return Err(format!(
            "expected initial FreshnessUnsatisfied to register visible-cutoff slot, got {initial:?}"
        )
        .into());
    }
    let mut saw_full_read = false;
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        if Instant::now() > deadline {
            return Err(
                "visible-cutoff boundary partition never settled to ResponseTooLarge".into(),
            );
        }
        if let Ok(ev) = accept_event_byte(&events, Duration::from_millis(100)).await
            && ev == b'R'
        {
            saw_full_read = true;
        }
        match h.stable.execute_named_query(query.clone(), &caller).await {
            // `TokenizedTextSlotState::BoundExceeded` maps to
            // `ExactTextProjectionPortError::ResponseTooLarge` (`RDB-LIMIT-0102`),
            // which `symbolic_query_tokenized.rs` currently routes through
            // `application_validation_failure` (downgrading the hint to `InputInvalid`
            // until that service-crate mapping is fixed in a follow-up). We also
            // assert `saw_full_read` and the positive `row_id == 100_000`
            // policy-probe witness below so a spurious `InputInvalid` before
            // provider execution can never false-pass this regression.
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    matches!(
                        e.code(),
                        riffdb_errors::ApplicationErrorCode::ResponseTooLarge
                            | riffdb_errors::ApplicationErrorCode::InputInvalid
                    )
                }) =>
            {
                if !saw_full_read {
                    return Err(
                        "visible-cutoff query refused before any FullPartitionRead ran".into(),
                    );
                }
                let witness_path = h.temp.path.join(CUTOFF_WITNESS_FILE);
                if !witness_path.exists() {
                    return Err(
                        "visible-cutoff scan never observed the row_id=100000 policy probe".into(),
                    );
                }
                let violation_path = h.temp.path.join(CUTOFF_VIOLATION_FILE);
                if violation_path.exists() {
                    let msg = fs::read_to_string(&violation_path)?;
                    return Err(format!("visible-cutoff boundary violated: {msg}").into());
                }
                return Ok(());
            }
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                }) =>
            {
                continue;
            }
            other => {
                return Err(format!(
                    "expected ResponseTooLarge at 100,001 visible rows, got {other:?}"
                )
                .into());
            }
        }
    }
}

// req: FTS-007
pub(super) async fn protected_text_relationship_transient_budget_contention_repro() -> TestResult<()>
{
    let mut h = Harness::boot(CONTENTION_REPRO_BOOT).await?;
    let paused = tokio::net::UnixListener::bind(h.temp.path.join(CONTENTION_PAUSED_SOCKET))?;
    let events = tokio::net::UnixListener::bind(h.temp.path.join(ATTEMPT_EVENT_SOCKET))?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;

    // Iteration 1 (`org_tag = 310, size = 0`): bring Slot 1 to Ready.
    let seed_org = |org_tag: u16, size: usize| {
        let org = ApplicationValue::Uuid(org_uuid(org_tag));
        let item = ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("repro-doc-{org_tag}")),
                ),
                ("org_id".to_owned(), org.clone()),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(ApplicationUuid::from_text(OTHER_PRINCIPAL).unwrap()),
                ),
                (
                    "title".to_owned(),
                    ApplicationValue::String("relationship needle".to_owned()),
                ),
                (
                    "payload".to_owned(),
                    ApplicationValue::String(String::new()),
                ),
                (
                    "row_ids".to_owned(),
                    ApplicationValue::List(vec![ApplicationValue::U64(500)]),
                ),
            ]),
        )
        .unwrap();
        let grants: Vec<_> = (0..2_u64)
            .map(|grant_id| {
                ApplicationCommand::new(
                    "SeedTextPayloadGrant",
                    Some(1),
                    BTreeMap::from([
                        (
                            "request_key".to_owned(),
                            ApplicationValue::String(format!("repro-grant-{org_tag}-{grant_id}")),
                        ),
                        ("org_id".to_owned(), org.clone()),
                        ("row_id".to_owned(), ApplicationValue::U64(500)),
                        ("grant_id".to_owned(), ApplicationValue::U64(grant_id)),
                        (
                            "payload".to_owned(),
                            ApplicationValue::String("x".repeat(size)),
                        ),
                    ]),
                )
                .unwrap()
            })
            .collect();
        (org, item, grants)
    };

    let (org1, item1, grants1) = seed_org(310, 0);
    h.stable
        .execute_command(item1, three_attempts(), &writer)
        .await?;
    let mut head1 = None;
    for g in grants1 {
        head1 = h
            .stable
            .execute_command(g, three_attempts(), &writer)
            .await?
            .commit_sequence;
    }
    let query1 = NamedQuery::new(
        ApplicationContract::Active,
        "SearchPayloadDocs".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), org1),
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
            .read_after_commit(head1.ok_or("missing head1")?)
            .with_maximum_attempts(one_attempt()),
    )?;
    let _ = h.stable.execute_named_query(query1.clone(), &caller).await;
    let _ = accept_event_byte(&events, Duration::from_secs(20)).await?;
    let r1 = h.stable.execute_named_query(query1, &caller).await?;
    if r1.fields.get("items").map(|f| f.records.len()) != Some(1) {
        return Err(format!("expected 1 row in org1, got {r1:?}").into());
    }

    // Iteration 2 (`org_tag = 311, size = 65_536`): writing `TextPayloadGrant`
    // invalidates Slot 1; the worker starts rebuilding Slot 1 and pauses inside
    // `policy_read_reservation` (leaving <= 1 MiB free in `ProviderBudget`).
    let (org2, item2, grants2) = seed_org(311, 65_536);
    h.stable
        .execute_command(item2, three_attempts(), &writer)
        .await?;
    let mut head2 = None;
    for g in grants2 {
        head2 = h
            .stable
            .execute_command(g, three_attempts(), &writer)
            .await?
            .commit_sequence;
    }
    let query2 = NamedQuery::new(
        ApplicationContract::Active,
        "SearchPayloadDocs".to_owned(),
        Some(h.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), org2),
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
            .read_after_commit(head2.ok_or("missing head2")?)
            .with_maximum_attempts(one_attempt()),
    )?;

    // Wait deterministically until the worker is paused inside `policy_read_reservation`!
    let p = accept_event_byte(&paused, Duration::from_secs(20)).await?;
    if p != b'P' {
        return Err(format!("expected pause signal, got {p:?}").into());
    }

    // While the worker holds `policy_read_reservation`, executing `query2`
    // deterministically reproduces `RDB-QUERY-0102 QueryUnavailable`!
    let contended = h.stable.execute_named_query(query2.clone(), &caller).await;
    if !matches!(
        &contended,
        Err(err) if err.semantic_error().is_some_and(|e| {
            e.code() == riffdb_errors::ApplicationErrorCode::QueryUnavailable
        })
    ) {
        return Err(format!(
            "deterministic reproduction expected transient QueryUnavailable while policy_read_reservation is held, got {contended:?}"
        )
        .into());
    }

    // Release the worker's `policy_read_reservation` barrier and verify `query2`
    // cleanly registers Slot 2, rebuilds with the 65,536-byte unrelated cover,
    // and answers `Found` with row 500 — proving the refusal was 100% transient!
    let mut rel = StdUnixStream::connect(h.temp.path.join(CONTENTION_RELEASE_SOCKET))?;
    rel.write_all(b"R")?;

    // Wait for Slot 1's selection, then register Slot 2 and wait for Slot 2's selection.
    let _ = accept_event_byte(&events, Duration::from_secs(20)).await?;
    let mut settled = None;
    for _ in 0..8 {
        match h.stable.execute_named_query(query2.clone(), &caller).await {
            Ok(res) => {
                settled = Some(res);
                break;
            }
            Err(err)
                if err.semantic_error().is_some_and(|e| {
                    e.code() == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                }) =>
            {
                let _ = accept_event_byte(&events, Duration::from_secs(20)).await?;
            }
            Err(other) => {
                return Err(format!(
                    "expected recovery after releasing policy-read budget pressure, got {other:?}"
                )
                .into());
            }
        }
    }
    let res2 = settled.ok_or("Slot 2 never settled after contention release")?;
    let rows = &res2
        .fields
        .get("items")
        .ok_or("missing items in org2")?
        .records;
    if rows.len() != 1 || rows[0].fields.get("row_id") != Some(&ApplicationValue::U64(500)) {
        return Err(format!("expected sole row 500 in org2, got {res2:?}").into());
    }
    Ok(())
}
