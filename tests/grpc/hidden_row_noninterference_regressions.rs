// req: RAP-006, RAP-007
use super::*;

pub(super) const HYDRATION_TRACE_FIXTURE: &str = "hydration-policy-fields";
pub(super) const HYDRATION_TRACE_DIRECTORY: &str = "hydration-traces";

// req: RAP-007, CTX-002
pub(super) async fn contextual_hydration_only_materializes_admitted_rows() -> TestResult<()> {
    use riffdb_types::CanonicalValue;

    let mut h = Harness::boot(HYDRATION_TRACE_FIXTURE).await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h.issue_capability(OTHER_PRINCIPAL, 0x22, true, 10).await?;
    let org = 264;
    h.write_event_docs(
        "SeedHydrationDocs",
        &writer,
        "hidden-hydration",
        org,
        &[(0, OTHER_PRINCIPAL, 99)],
    )
    .await?;
    h.write_event_docs(
        "SeedHydrationDocs",
        &caller,
        "visible-hydration",
        org,
        &[(2, CALLER_C, 42)],
    )
    .await?;
    let trigger = h
        .record_events(&caller, "hydration-trigger", org, &[(1, CALLER_C, 1)])
        .await?;
    let entity = h
        .bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "EventDoc")
        .ok_or("missing hydration entity")?;
    let key = |doc| {
        entity.primary_key().encode_entity(&[
            CanonicalValue::Uuid(org_uuid_bytes(org)),
            CanonicalValue::U64(doc),
        ])
    };
    let traces = h.temp.path.join(HYDRATION_TRACE_DIRECTORY);
    let hidden = traces.join(hydration_read_trace(key(0)?.as_bytes()));
    let visible = traces.join(hydration_read_trace(key(2)?.as_bytes()));
    fs::write(&hidden, [])?;
    fs::write(&visible, [])?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "HydrationScansAndPoint",
            BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org)))]),
        )?,
        "materialization-worker",
    )?;
    let batch = h
        .stable
        .consume_contextual_subscription(&consumer, 0, &caller)
        .await?;
    let [item] = batch.items.as_slice() else {
        return Err("expected one hydrated item".into());
    };
    assert_eq!(item.delivery.event.id.commit_sequence, trigger);
    let hidden = fs::read_to_string(hidden)?;
    assert!(
        !hidden.lines().any(|read| read == "full"),
        "hydration materialized a denied row: {hidden:?}",
    );
    let owner = entity
        .record()
        .fields()
        .iter()
        .find(|field| field.name() == "owner_id")
        .ok_or("missing owner field")?
        .id();
    let projection = owner.get().to_string();
    assert_eq!(hidden.lines().collect::<Vec<_>>(), [projection.as_str(); 3]);
    assert_eq!(
        fs::read_to_string(visible)?
            .lines()
            .filter(|read| *read == "full")
            .count(),
        2
    );
    h.shutdown().await
}

fn hydration_read_trace(key: &[u8]) -> String {
    let key_hex = key
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    format!("hydration-read-{key_hex}")
}

pub(super) async fn contextual_hydration_has_one_hidden_work_allowance() -> TestResult<()> {
    let mut h = Harness::boot("hydration-hidden-ceiling").await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let per_scan = QUERY_HIDDEN_CEILING / 2;

    // No hidden events are emitted for these rows: the event-pull budget is
    // separate, and the single trigger is visible in every case.
    let mut mismatches = Vec::new();
    for (org_tag, hidden) in [
        (251, QUERY_HIDDEN_CEILING),
        (252, per_scan),
        (253, per_scan + 1),
    ] {
        for start in (0..hidden).step_by(1_024) {
            let entries = (start..hidden.min(start + 1_024))
                .map(|doc| (doc, OTHER_PRINCIPAL, 0))
                .collect::<Vec<_>>();
            h.write_event_docs(
                "SeedHydrationDocs",
                &writer,
                &format!("hydrate-{org_tag}-{start}"),
                org_tag,
                &entries,
            )
            .await?;
        }
        h.record_events(
            &caller,
            &format!("trigger-{org_tag}"),
            org_tag,
            &[(hidden, CALLER_C, 11)],
        )
        .await?;

        let scenarios: &[(&str, bool)] = match org_tag {
            251 => &[("DocSubscription", true)],
            252 => &[
                ("TwoHydrationScans", false),
                ("HydrationScansAndPoint", true),
            ],
            _ => &[("DocSubscription", false), ("TwoHydrationScans", true)],
        };
        for &(subscription, expect_limit) in scenarios {
            let consumer = ApplicationEventConsumer::new(
                ApplicationReactiveOperation::new(
                    h.reactive_module_hash,
                    subscription,
                    BTreeMap::from([(
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(org_uuid(org_tag)),
                    )]),
                )?,
                "hydrate-worker",
            )?;
            match h.stable.consume_contextual_subscription(&consumer, 0, &caller).await {
                Err(err) if expect_limit && error_mentions_hidden_work_ceiling(&err) => {}
                Ok(batch) if !expect_limit && batch.items.len() == 1 => {}
                Ok(batch) => mismatches.push(format!(
                    "{subscription} with {hidden} hidden rows: expected limit={expect_limit}, got {} items",
                    batch.items.len(),
                )),
                Err(err) => mismatches.push(format!(
                    "{subscription} with {hidden} hidden rows: expected limit={expect_limit}, got {err:?}",
                )),
            }
            if org_tag == 251 {
                // Bring hydration below the ceiling without advancing the event stream.
                h.stable
                    .execute_command(
                        reassign_anchor(org_tag, 1, "unblock-hydration", CALLER_C)?,
                        three_attempts(),
                        &writer,
                    )
                    .await?;
                let retry = h
                    .stable
                    .consume_contextual_subscription(&consumer, 0, &caller)
                    .await?;
                if !matches!(retry.items.as_slice(), [item] if item.delivery.attempt == 1) {
                    mismatches.push(format!(
                        "refused hydration must leave the trigger available at attempt 1; got {:?}",
                        retry
                            .items
                            .iter()
                            .map(|item| item.delivery.attempt)
                            .collect::<Vec<_>>(),
                    ));
                }
            }
        }
    }
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(mismatches.join("\n").into())
    }
}

const NOTIFICATION_PROBE_SOCKET: &str = "notify.sock";

pub(super) fn install_child_commit_notification_probe() {
    let Some(path) = std::env::var_os(LIFECYCLE_PROBE_ENV) else {
        return;
    };
    let socket_path = PathBuf::from(path).with_file_name(NOTIFICATION_PROBE_SOCKET);
    let _ = riffdb_server::test_fixtures::install_commit_notification_read_probe(move || {
        if let Ok(socket) = std::os::unix::net::UnixDatagram::unbound()
            && socket.set_nonblocking(true).is_ok()
        {
            let _ = socket.send_to(&[1], &socket_path);
        }
    });
}

pub(super) async fn ordinary_commit_wakeups_do_not_report_hidden_progress() -> TestResult<()> {
    use riffdb_client_rust::ApplicationEventPullDisposition;

    const WAIT: u64 = 30_000_000_000;
    let mut h = Harness::boot("notification-limit").await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h.issue_capability(OTHER_PRINCIPAL, 0x22, false, 10).await?;
    let socket = tokio::net::UnixDatagram::bind(h.temp.path.join(NOTIFICATION_PROBE_SOCKET))?;
    let mut mismatches = Vec::new();
    let org_tag = 254;

    for (scenario, (operation, notifications)) in
        [("tail", 255), ("DocStream", 256), ("DocSubscription", 256)]
            .into_iter()
            .enumerate()
    {
        // This latest commit gives each fresh subscriber an initial wakeup.
        let first_row = 1 + 256 * scenario as u64;
        h.seed_public_items_range(&writer, &format!("start-{operation}"), 255, first_row, 1)
            .await?;
        let module_hash = h.reactive_module_hash;
        let mut stable = h.stable.clone();
        let mut raw = h.client.clone();
        let pull = async {
            if operation == "tail" {
                let result = raw
                    .tail_events(
                        v1::TailEventsRequest {
                            request_id: fresh_request_id_bytes()?,
                            selection: Some(v1::EventSelection {
                                event_name: "DocRecorded".to_owned(),
                                partition: vec![v1::EventPartitionComponent {
                                    name: "org_id".to_owned(),
                                    value: Some(v1::Value {
                                        kind: Some(v1::value::Kind::UuidValue(
                                            org_uuid_bytes(org_tag).to_vec(),
                                        )),
                                    }),
                                }],
                                selected_fields: vec!["doc_id".to_owned()],
                            }),
                            page: Some(v1::PageRequest {
                                limit: Some(1),
                                cursor: None,
                            }),
                            maximum_wait_nanos: WAIT,
                            ..Default::default()
                        },
                        &caller,
                    )
                    .await?;
                let page = result.page.as_ref().ok_or("missing tail page")?;
                if page.disposition != v1::EventPageDisposition::Page as i32
                    || !page.items.is_empty()
                    || !page.next_cursor.is_empty()
                    || result.wait_timed_out
                {
                    return Err(format!("ordinary tail page expected, got {result:?}").into());
                }
            } else {
                let consumer = ApplicationEventConsumer::new(
                    ApplicationReactiveOperation::new(
                        module_hash,
                        operation,
                        BTreeMap::from([(
                            "org_id".to_owned(),
                            ApplicationValue::Uuid(org_uuid(org_tag)),
                        )]),
                    )?,
                    "notification-test",
                )?;
                let (disposition, len, wait_timed_out) = if operation == "DocStream" {
                    let batch = stable
                        .consume_event_stream(
                            &consumer,
                            EventConsumerOptions {
                                batch_limit: 1,
                                in_flight_limit: 1,
                                lease_seconds: 60,
                                maximum_wait_nanos: WAIT,
                            },
                            &caller,
                        )
                        .await?;
                    (batch.disposition, batch.events.len(), batch.wait_timed_out)
                } else {
                    let batch = stable
                        .consume_contextual_subscription(&consumer, WAIT, &caller)
                        .await?;
                    (batch.disposition, batch.items.len(), batch.wait_timed_out)
                };
                if disposition != ApplicationEventPullDisposition::Ready
                    || len != 0
                    || wait_timed_out
                {
                    return Err(format!(
                        "{operation}: expected empty Ready, got {disposition:?} with {len} items"
                    )
                    .into());
                }
            }
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        };
        let drive = async {
            let mut byte = [0];
            // The hub may coalesce pending hints under Group. Write only after
            // the daemon requests its next notification, never by timing sleeps.
            for notification in 0..notifications {
                tokio::time::timeout(Duration::from_secs(5), socket.recv(&mut byte))
                    .await
                    .map_err(|_| {
                        format!("{operation}: missing notification read {notification}")
                    })??;
                if notification == 0 {
                    continue;
                }
                h.seed_public_items_range(
                    &writer,
                    &format!("{operation}-{notification}"),
                    255,
                    first_row + notification,
                    1,
                )
                .await?;
            }
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        };
        let (answer, driven) = tokio::join!(pull, drive);
        driven?;
        if let Err(error) = answer {
            mismatches.push(error.to_string());
        }
    }
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(mismatches.join("\n").into())
    }
}

const TEXT_REBUILD_FIXTURE: &str = "text-rebuild-payload";

pub(super) fn reserve_fixture_provider_work()
-> TestResult<Option<riffdb_types::exact_provider_budget_v1::Reservation>> {
    if !std::env::var_os(LIFECYCLE_PROBE_ENV).is_some_and(|path| {
        Path::new(&path).parent().is_some_and(|directory| {
            directory
                .file_name()
                .is_some_and(|name| name.to_string_lossy().contains(TEXT_REBUILD_FIXTURE))
        })
    }) {
        return Ok(None);
    }
    use riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES;
    assert!(
        riffdb_server::test_fixtures::install_exact_provider_policy_read_probe(
            |budget, page_allowance| {
                let census = budget.observation().expect("fixture budget census");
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
                    .expect("fixture policy read pressure")
            },
        )
    );
    // The free window must also hold the worker's snapshot and source-pin
    // ownership of recent uncheckpointed writes, 60-80 MB here. It stays too
    // small for a full page of 64 KiB hidden records: owning that page before
    // policy admission leaves the rebuild unable to settle. Each protected
    // policy read is still squeezed to its own margin above.
    Ok(Some(
        riffdb_server::test_fixtures::reserve_exact_provider_fixture_work(
            EXACT_PROVIDER_BUDGET_BYTES - 128 * 1024 * 1024,
        )
        .map_err(|_| "could not hold unrelated provider work")?,
    ))
}

pub(super) async fn protected_text_rebuild_ignores_hidden_payload_size() -> TestResult<()> {
    let mut h = Harness::boot(TEXT_REBUILD_FIXTURE).await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let owner_id = ApplicationUuid::from_text(OTHER_PRINCIPAL)?;
    let mut visible_rows = Vec::new();
    for (org_tag, payload_size) in [(256, 1), (257, 65_536)] {
        let payload = "x".repeat(payload_size);
        // One 500-key provider page. Hidden rows differ only in an unrelated
        // field, not their policy evidence, text, order, or number.
        let mut head = None;
        for start in (0..500_u64).step_by(8).chain(std::iter::once(500)) {
            let (owner, title, payload, credential) = if start == 500 {
                (
                    ApplicationUuid::from_text(CALLER_C)?,
                    "visible needle",
                    "x",
                    &caller,
                )
            } else {
                (owner_id.clone(), "hidden needle", payload.as_str(), &writer)
            };
            let command = ApplicationCommand::new(
                "SeedTextPayloadItems",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String(format!("text-{org_tag}-{start}")),
                    ),
                    (
                        "org_id".to_owned(),
                        ApplicationValue::Uuid(org_uuid(org_tag)),
                    ),
                    ("owner_id".to_owned(), ApplicationValue::Uuid(owner)),
                    (
                        "title".to_owned(),
                        ApplicationValue::String(title.to_owned()),
                    ),
                    (
                        "payload".to_owned(),
                        ApplicationValue::String(payload.to_owned()),
                    ),
                    (
                        "row_ids".to_owned(),
                        ApplicationValue::List(
                            (start..(start + 8).min(if start == 500 { 501 } else { 500 }))
                                .map(ApplicationValue::U64)
                                .collect(),
                        ),
                    ),
                ]),
            )?;
            let committed = h
                .stable
                .execute_command(command, three_attempts(), credential)
                .await?
                .commit_sequence
                .ok_or("missing text fixture commit")?;
            head = Some(committed);
        }
        let head = head.ok_or("missing text fixture head")?;
        let query = NamedQuery::new(
            ApplicationContract::Active,
            "SearchPayloadDocs".to_owned(),
            Some(h.query_module_hash),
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
        )?;
        let deadline = std::time::Instant::now() + Duration::from_secs(8);
        let result =
            loop {
                match h.stable.execute_named_query(query.clone(), &caller).await {
                    Err(error)
                        if std::time::Instant::now() < deadline
                            && error.semantic_error().is_some_and(|error| {
                                error.code()
                                    == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                            }) =>
                    {
                        tokio::task::yield_now().await
                    }
                    result => break result.map_err(|error| {
                        let stderr = riffdb_testkit_server::process::stderr_log_tail(
                            &h.temp.path.join("daemon.stderr"),
                            20,
                        );
                        format!(
                            "rebuild with hidden payload size {payload_size}: {error:?}\n{stderr}"
                        )
                    })?,
                }
            };
        let rows = result
            .fields
            .get("items")
            .ok_or("missing search items")?
            .records
            .clone();
        if rows.len() != 1
            || rows[0].fields.get("row_id") != Some(&ApplicationValue::U64(500))
            || result.next_cursor.is_some()
        {
            return Err(
                format!("expected the sole visible item with no cursor, got {result:?}").into(),
            );
        }
        visible_rows.push(rows);
    }
    if visible_rows[0] != visible_rows[1] {
        return Err("visible search results changed with hidden payload size".into());
    }
    Ok(())
}

pub(super) async fn protected_text_relationship_ignores_unrelated_cover() -> TestResult<()> {
    let mut h = Harness::boot("text-rebuild-payload-relationship").await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let mut expected = None;
    for (org_tag, size) in [(260, 0), (261, 65_536)] {
        let org = ApplicationValue::Uuid(org_uuid(org_tag));
        let seed = ApplicationCommand::new(
            "SeedTextPayloadItems",
            Some(1),
            BTreeMap::from([
                (
                    "request_key".to_owned(),
                    ApplicationValue::String(format!("relationship-doc-{org_tag}")),
                ),
                ("org_id".to_owned(), org.clone()),
                (
                    "owner_id".to_owned(),
                    ApplicationValue::Uuid(ApplicationUuid::from_text(OTHER_PRINCIPAL)?),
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
        )?;
        h.stable
            .execute_command(seed, three_attempts(), &writer)
            .await?;
        let mut head = None;
        for grant_id in 0..2 {
            let seed = ApplicationCommand::new(
                "SeedTextPayloadGrant",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String(format!(
                            "relationship-grant-{org_tag}-{grant_id}"
                        )),
                    ),
                    ("org_id".to_owned(), org.clone()),
                    ("row_id".to_owned(), ApplicationValue::U64(500)),
                    ("grant_id".to_owned(), ApplicationValue::U64(grant_id)),
                    (
                        "payload".to_owned(),
                        ApplicationValue::String("x".repeat(size)),
                    ),
                ]),
            )?;
            head = h
                .stable
                .execute_command(seed, three_attempts(), &writer)
                .await?
                .commit_sequence;
        }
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
                .read_after_commit(head.ok_or("missing grant commit")?)
                .with_maximum_attempts(one_attempt()),
        )?;
        let deadline = std::time::Instant::now() + Duration::from_secs(8);
        let result = loop {
            match h.stable.execute_named_query(query.clone(), &caller).await {
                Err(error)
                    if std::time::Instant::now() < deadline
                        && error.semantic_error().is_some_and(|error| {
                            error.code()
                                == riffdb_errors::ApplicationErrorCode::FreshnessUnsatisfied
                        }) =>
                {
                    tokio::task::yield_now().await
                }
                result => {
                    break result
                        .map_err(|error| format!("relationship cover size {size}: {error:?}"))?;
                }
            }
        };
        let rows = &result
            .fields
            .get("items")
            .ok_or("missing search items")?
            .records;
        if rows.len() != 1
            || rows[0].fields.get("row_id") != Some(&ApplicationValue::U64(500))
            || result.next_cursor.is_some()
        {
            return Err(
                format!("expected the sole relationship-admitted item, got {result:?}").into(),
            );
        }
        if expected.as_ref().is_some_and(|expected| expected != rows) {
            return Err("relationship-admitted row changed with unrelated cover size".into());
        }
        expected = Some(rows.clone());
    }
    Ok(())
}

const CONTEXTUAL_PREPARATION_SOCKET: &str = "prepared.sock";
const REACTION_CATALOG_SOCKET: &str = "reaction-catalog.sock";
const EXPIRE_HYDRATED_LEASE_MARKER: &str = "expire-hydrated-lease";
const HYDRATION_EXECUTION_SOCKET: &str = "hydration-execution.sock";
pub(super) const HYDRATION_CATALOG_FIXTURE: &str = "hydration-catalog-retry";

// req: RAP-007, CTX-002
pub(super) async fn a_catalog_change_during_hydration_does_not_restart_its_hidden_allowance()
-> TestResult<()> {
    use riffdb_errors::PublicErrorKind;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Version changes with text indexes are refused by the catalog's
    // compatibility guard, independently of hydration.
    let mut contract = CONTRACT_SOURCE.to_owned();
    while let Some(start) = contract.find("    text_index ") {
        let end = contract[start..]
            .find("\n    )\n")
            .ok_or("fixture text index end")?;
        contract.replace_range(start..start + end + "\n    )\n".len(), "");
    }
    let mut h = Harness::boot_with_contract(
        HYDRATION_CATALOG_FIXTURE,
        RPC_TIMEOUT,
        contract.clone(),
        false,
    )
    .await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h.issue_capability(OTHER_PRINCIPAL, 0x22, true, 10).await?;
    let org = 266;
    h.write_event_docs(
        "SeedHydrationDocs",
        &writer,
        "catalog-hidden",
        org,
        &[(0, OTHER_PRINCIPAL, 99)],
    )
    .await?;
    h.write_event_docs(
        "SeedHydrationDocs",
        &caller,
        "catalog-visible",
        org,
        &[(2, CALLER_C, 42)],
    )
    .await?;
    let entity = h
        .bundle
        .schema()
        .entities()
        .iter()
        .find(|entity| entity.name() == "EventDoc")
        .ok_or("missing hydration entity")?;
    let hidden_key = entity.primary_key().encode_entity(&[
        riffdb_types::CanonicalValue::Uuid(org_uuid_bytes(org)),
        riffdb_types::CanonicalValue::U64(0),
    ])?;
    let hidden_trace = h
        .temp
        .path
        .join(HYDRATION_TRACE_DIRECTORY)
        .join(hydration_read_trace(hidden_key.as_bytes()));
    fs::write(&hidden_trace, [])?;
    let trigger = h
        .record_events(&caller, "catalog-trigger", org, &[(1, CALLER_C, 1)])
        .await?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "HydrationScansAndPoint",
            BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org)))]),
        )?,
        "catalog-retry-worker",
    )?;
    let successor = contract.replacen(
        "HiddenRowNoninterference version 1",
        "HiddenRowNoninterference version 2",
        1,
    );
    let candidate = riffdb_contract_compiler::compile_contract_successor(&successor, &h.bundle)
        .map_err(|error| format!("compile additive successor: {error:?}"))?;
    let activation = v1::DeployContractRequest {
        request_id: fresh_request_id_bytes()?,
        source: successor,
        expected_active_version: Some(1),
        expected_active_bundle_hash: h.bundle.bundle_hash().as_bytes().to_vec(),
        expected_candidate_bundle_hash: candidate.bundle_hash().as_bytes().to_vec(),
        ..Default::default()
    };
    // A row written under the successor is outside the bound program's
    // catalog, so the paused hydration observes the catalog change.
    let successor_row = ApplicationCommand::new(
        "SeedHydrationDocs",
        Some(2),
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String("catalog-successor-row".to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org))),
            (
                "entries".to_owned(),
                ApplicationValue::List(vec![ApplicationValue::Record(BTreeMap::from([
                    ("doc_id".to_owned(), ApplicationValue::U64(3)),
                    (
                        "owner_id".to_owned(),
                        ApplicationValue::Uuid(ApplicationUuid::from_text(CALLER_C)?),
                    ),
                    ("amount".to_owned(), ApplicationValue::I64(7)),
                ]))]),
            ),
        ]),
    )?;
    let listener = tokio::net::UnixListener::bind(h.temp.path.join(HYDRATION_EXECUTION_SOCKET))?;
    let mut stable = h.stable.clone();
    let pull = stable.consume_contextual_subscription(&consumer, 0, &caller);
    let change_catalog = async {
        let (mut pipe, _) =
            tokio::time::timeout(Duration::from_secs(6), listener.accept()).await??;
        tokio::time::timeout(Duration::from_secs(6), pipe.read_u8()).await??;
        let deploy = h
            .client
            .deploy_contract(activation, &h.admin)
            .await
            .map_err(|error| format!("activate additive successor: {error:?}"))?;
        if !matches!(&deploy.result, Some(v1::deploy_contract_response::Result::Activated(active))
            if active.contract_version == 2)
        {
            return Err(format!("activate fixture successor: {deploy:?}").into());
        }
        h.stable
            .execute_command(successor_row, three_attempts(), &caller)
            .await
            .map_err(|error| format!("write successor row: {error:?}"))?;
        pipe.write_all(&[1]).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    let (result, changed) = tokio::join!(pull, change_catalog);
    changed?;
    // HydrationScansAndPoint reads the hidden row at most three times in one
    // pass. A restarted pass would read it again with a fresh allowance.
    let hidden_reads = fs::read_to_string(&hidden_trace)?.lines().count();
    if hidden_reads > 3 {
        return Err(format!(
            "a catalog change restarted hydration over hidden rows: {hidden_reads} hidden reads"
        )
        .into());
    }
    match result {
        Err(ApplicationClientError::Client(ClientError::Public(error)))
            if error.kind() == PublicErrorKind::StorageUnavailable => {}
        other => {
            return Err(format!(
                "a catalog change during hydration must refuse rather than restart it, got {other:?}"
            )
            .into());
        }
    }
    let retry = h
        .stable
        .consume_contextual_subscription(&consumer, 0, &caller)
        .await?;
    let [item] = retry.items.as_slice() else {
        return Err("the refused hydration lost its trigger".into());
    };
    assert_eq!(item.delivery.attempt, 1);
    assert_eq!(item.delivery.event.id.commit_sequence, trigger);
    h.shutdown().await
}

pub(super) fn install_child_contextual_preparation_probe() {
    use riffdb_server::test_fixtures::install_contextual_lease_prepared_probe;
    if let Some(path) = std::env::var_os(LIFECYCLE_PROBE_ENV).map(PathBuf::from) {
        assert!(install_contextual_lease_prepared_probe(
            one_shot_socket_pause(path.with_file_name(CONTEXTUAL_PREPARATION_SOCKET),)
        ));
        assert!(
            riffdb_service::install_before_protected_reaction_command_probe(one_shot_socket_pause(
                path.with_file_name(REACTION_CATALOG_SOCKET)
            ),)
        );
        assert!(
            riffdb_service::install_before_contextual_hydration_execution_probe(
                one_shot_socket_pause(path.with_file_name(HYDRATION_EXECUTION_SOCKET)),
            )
        );
        let marker = path.with_file_name(EXPIRE_HYDRATED_LEASE_MARKER);
        let traces = path.with_file_name(HYDRATION_TRACE_DIRECTORY);
        if traces.is_dir() {
            assert!(riffdb_storage_redb::install_entity_materialization_probe(
                move |target, fields| {
                    use std::io::Write;
                    let trace = traces.join(hydration_read_trace(target.key().as_bytes()));
                    if let Ok(mut file) = fs::OpenOptions::new().append(true).open(trace) {
                        match fields {
                            None => writeln!(file, "full"),
                            Some(fields) => {
                                let field_ids = fields
                                    .iter()
                                    .map(|field| field.get().to_string())
                                    .collect::<Vec<_>>()
                                    .join(",");
                                writeln!(file, "{field_ids}")
                            }
                        }
                        .expect("write snapshot read trace");
                    }
                },
            ));
        }
        assert!(
            riffdb_server::test_fixtures::install_hydrated_lease_expiry_probe(move |rechecking| {
                match std::fs::read(&marker).as_deref() {
                    Ok(b"initial") => true,
                    Ok(b"recheck") => rechecking,
                    _ => false,
                }
            },)
        );
    }
}

fn one_shot_socket_pause(path: PathBuf) -> impl Fn() + Send + Sync + 'static {
    use std::io::{Read, Write};
    use std::sync::atomic::AtomicBool;
    let used = AtomicBool::new(false);
    move || {
        if !used.load(Ordering::Acquire)
            && let Ok(mut pipe) = std::os::unix::net::UnixStream::connect(&path)
            && !used.swap(true, Ordering::AcqRel)
            && pipe.set_read_timeout(Some(Duration::from_secs(10))).is_ok()
            && pipe
                .set_write_timeout(Some(Duration::from_secs(10)))
                .is_ok()
            && pipe.write_all(&[1]).is_ok()
        {
            let _ = pipe.read_exact(&mut [0]);
        }
    }
}

// req: RAP-007, CTX-002
pub(super) async fn contextual_preparation_cannot_outlive_its_rank_view() -> TestResult<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut h = Harness::boot("contextual-prepared-rank").await?;
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let org = 262;
    let events = [(0, OTHER_PRINCIPAL, 1), (1, CALLER_C, 1)];
    let trigger = h
        .record_events(&writer, "prepared-rank-trigger", org, &events)
        .await?;
    let consumer = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocSubscription",
            BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org)))]),
        )?,
        "prepared-worker",
    )?;
    let listener = tokio::net::UnixListener::bind(h.temp.path.join(CONTEXTUAL_PREPARATION_SOCKET))?;
    let mut stable = h.stable.clone();
    let pull = stable.consume_contextual_subscription(&consumer, 0, &caller);
    let make_visible = async {
        let (mut pipe, _) =
            tokio::time::timeout(Duration::from_secs(6), listener.accept()).await??;
        tokio::time::timeout(Duration::from_secs(6), pipe.read_u8()).await??;
        h.stable
            .execute_command(
                reassign_anchor(org, 0, "rank-view-change", CALLER_C)?,
                three_attempts(),
                &writer,
            )
            .await?;
        pipe.write_all(&[1]).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    let (result, changed) = tokio::join!(pull, make_visible);
    changed?;
    let error = result.expect_err("a preparation stale before hydration must not spend a lease");
    if !matches!(&error, ApplicationClientError::Client(ClientError::Public(error))
        if error.kind() == riffdb_errors::PublicErrorKind::StorageUnavailable)
    {
        return Err(format!("expected retryable preparation conflict, got {error:?}").into());
    }
    h.stable
        .execute_command(
            reassign_anchor(org, 0, "rank-view-reset", OTHER_PRINCIPAL)?,
            three_attempts(),
            &writer,
        )
        .await?;
    let retry = h
        .stable
        .consume_contextual_subscription(&consumer, 0, &caller)
        .await?;
    let [item] = retry.items.as_slice() else {
        return Err("retry lost the unspent trigger".into());
    };
    assert_eq!(item.delivery.attempt, 1);
    assert_eq!(item.delivery.event.id.commit_sequence, trigger);
    assert_eq!(item.delivery.event.id.event_ordinal, 0);
    Ok(())
}

// req: CTX-002
pub(super) async fn an_expired_hydrated_lease_does_not_spend_an_attempt() -> TestResult<()> {
    use riffdb_errors::PublicErrorKind;
    let mut h = Harness::boot("contextual-prepared-expiry").await?;
    let protected = h.issue_capability(CALLER_C, 0x23, true, 10).await?;
    let unprotected = h.issue_capability(OTHER_PRINCIPAL, 0x24, false, 10).await?;
    let org = 263;
    let trigger = h
        .record_events(&protected, "expiry-trigger", org, &[(0, CALLER_C, 1)])
        .await?;
    let operation = ApplicationReactiveOperation::new(
        h.reactive_module_hash,
        "DocSubscription",
        BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org)))]),
    )?;
    let marker = h.temp.path.join(EXPIRE_HYDRATED_LEASE_MARKER);
    for (name, caller, phase) in [
        ("protected-expiry-worker", &protected, b"initial".as_slice()),
        (
            "unprotected-expiry-worker",
            &unprotected,
            b"initial".as_slice(),
        ),
        (
            "protected-recheck-expiry",
            &protected,
            b"recheck".as_slice(),
        ),
        (
            "unprotected-recheck-expiry",
            &unprotected,
            b"recheck".as_slice(),
        ),
    ] {
        let consumer = ApplicationEventConsumer::new(operation.clone(), name)?;
        std::fs::write(&marker, phase)?;
        let refused = h
            .stable
            .consume_contextual_subscription(&consumer, 0, caller)
            .await;
        std::fs::remove_file(&marker)?;
        if !matches!(&refused, Err(ApplicationClientError::Client(ClientError::Public(error)))
            if error.kind() == PublicErrorKind::StorageUnavailable)
        {
            return Err(
                format!("{name}: expected retryable expiry refusal, got {refused:?}").into(),
            );
        }
        let retry = h
            .stable
            .consume_contextual_subscription(&consumer, 0, caller)
            .await?;
        let [item] = retry.items.as_slice() else {
            return Err(format!("{name}: retry lost the unspent trigger").into());
        };
        assert_eq!(item.delivery.attempt, 1);
        assert_eq!(item.delivery.event.id.commit_sequence, trigger);
        assert_eq!(item.delivery.event.id.event_ordinal, 0);
    }
    Ok(())
}

// req: RAP-008, RAP-007
pub(super) async fn a_new_protected_reaction_cannot_use_a_retired_trigger_bundle() -> TestResult<()>
{
    for (retire_on_activation, hardened, execution_fault) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (false, false, true),
    ] {
        check_trigger_bundle_retirement(retire_on_activation, hardened, execution_fault).await?;
    }
    Ok(())
}

async fn check_trigger_bundle_retirement(
    retire_on_activation: bool,
    hardened: bool,
    execution_fault: bool,
) -> TestResult<()> {
    use riffdb_errors::{ApplicationErrorCode, PublicErrorKind};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Only this fixture omits FTS: version changes with text indexes are
    // rejected by the catalog's compatibility guard, independently of reactions.
    let mut contract = CONTRACT_SOURCE.to_owned();
    while let Some(start) = contract.find("    text_index ") {
        let end = contract[start..]
            .find("\n    )\n")
            .ok_or("fixture text index end")?;
        contract.replace_range(start..start + end + "\n    )\n".len(), "");
    }
    if execution_fault {
        let command = contract
            .find("  command RecordSingleReaction {")
            .ok_or("fixture reaction command")?;
        let offset = contract[command..]
            .find("set doc.amount = amount")
            .ok_or("fixture reaction amount")?;
        let start = command + offset;
        contract.replace_range(
            start..start + "set doc.amount = amount".len(),
            "set doc.amount = amount + 9223372036854775807",
        );
    }
    let mut h = Harness::boot_with_contract(
        "reaction-catalog-fence",
        RPC_TIMEOUT,
        contract.clone(),
        hardened,
    )
    .await?;
    let caller = h.issue_capability(CALLER_C, 0x23, true, 10).await?;
    let org = 263;
    h.record_events(
        &caller,
        "reaction-catalog-trigger",
        org,
        &[(2, CALLER_C, 20)],
    )
    .await?;
    let subscription = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocSubscription",
            BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org)))]),
        )?,
        "retirement-worker",
    )?;
    let batch = h
        .stable
        .consume_contextual_subscription(&subscription, 0, &caller)
        .await
        .map_err(|error| format!("pull pre-activation trigger: {error:?}"))?;
    let reaction = batch
        .items
        .first()
        .ok_or("missing trigger")?
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "followup")
        .ok_or("missing reaction")?;

    // Exercise both retirement with an unchanged active hash and retirement
    // during activation, when there may be no explicit serving-floor row.
    let successor = contract.replacen(
        "HiddenRowNoninterference version 1",
        "HiddenRowNoninterference version 2",
        1,
    );
    let candidate = riffdb_contract_compiler::compile_contract_successor(&successor, &h.bundle)
        .map_err(|error| format!("compile additive successor: {error:?}"))?;
    let activation = v1::DeployContractRequest {
        request_id: fresh_request_id_bytes()?,
        source: successor,
        expected_active_version: Some(1),
        expected_active_bundle_hash: h.bundle.bundle_hash().as_bytes().to_vec(),
        expected_candidate_bundle_hash: candidate.bundle_hash().as_bytes().to_vec(),
        ..Default::default()
    };
    let retirement = if retire_on_activation {
        v1::DeployContractRequest {
            retire_serving_versions_before: Some(2),
            ..activation
        }
    } else {
        let deploy = h
            .client
            .deploy_contract(activation, &h.admin)
            .await
            .map_err(|error| format!("activate additive successor: {error:?}"))?;
        assert!(
            matches!(&deploy.result, Some(v1::deploy_contract_response::Result::Activated(active))
                if active.contract_version == 2),
            "deploy fixture catalog: {deploy:?}; compatibility: {:?}",
            candidate.compatibility()
        );
        v1::DeployContractRequest {
            request_id: fresh_request_id_bytes()?,
            expected_active_version: Some(2),
            retire_serving_versions_before: Some(2),
            ..Default::default()
        }
    };

    let listener = tokio::net::UnixListener::bind(h.temp.path.join(REACTION_CATALOG_SOCKET))?;
    let mut stable = h.stable.clone();
    let command = record_followup_command_with_version(org, None)?;
    let execute = stable.execute_contextual_reaction(&subscription, reaction, command, &caller);
    let retire = async {
        let (mut pipe, _) =
            tokio::time::timeout(Duration::from_secs(6), listener.accept()).await??;
        tokio::time::timeout(Duration::from_secs(6), pipe.read_u8()).await??;
        let retire = h
            .client
            .deploy_contract(retirement, &h.admin)
            .await
            .map_err(|error| format!("retire trigger version: {error:?}"))?;
        assert!(
            matches!(&retire.result, Some(v1::deploy_contract_response::Result::Activated(active))
            if active.contract_version == 2),
            "retire fixture catalog: {retire:?}"
        );
        pipe.write_all(&[1]).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    };
    let (result, retired) = tokio::join!(execute, retire);
    retired?;
    match result {
        Err(ApplicationClientError::Client(ClientError::Public(error)))
            if error.kind() == PublicErrorKind::ContractMismatch => {}
        Err(error)
            if error
                .semantic_error()
                .is_some_and(|error| error.code() == ApplicationErrorCode::ContractMismatch) => {}
        other => {
            return Err(format!(
                "retired trigger bundle must return ContractMismatch, got {other:?}"
            )
            .into());
        }
    }
    let commits = h
        .client
        .scan_commits(
            v1::ScanCommitsRequest {
                request_id: fresh_request_id_bytes()?,
                page: Some(v1::PageRequest {
                    limit: Some(16),
                    cursor: None,
                }),
                observed_history_incarnation: None,
            },
            &h.admin,
        )
        .await
        .map_err(|error| format!("scan application commits after retirement: {error:?}"))?
        .page
        .ok_or("missing commit scan")?;
    assert!(commits.next_cursor.is_none());
    assert_eq!(commits.items.len(), 1, "only the trigger may commit");
    h.shutdown().await
}

const LEASE_PROBE_SOCKET: &str = "lease.sock";

pub(super) fn install_child_protected_lease_probe() {
    use std::io::{Read, Write};
    use std::sync::atomic::AtomicBool;

    let Some(path) = std::env::var_os(LIFECYCLE_PROBE_ENV) else {
        return;
    };
    let socket_path = PathBuf::from(path).with_file_name(LEASE_PROBE_SOCKET);
    let used = AtomicBool::new(false);
    let _ = riffdb_server::test_fixtures::install_protected_lease_validation_probe(move |event| {
        if used.load(Ordering::Acquire) {
            return;
        }
        if let Ok(mut socket) = std::os::unix::net::UnixStream::connect(&socket_path)
            && !used.swap(true, Ordering::AcqRel)
            && socket
                .set_write_timeout(Some(Duration::from_secs(10)))
                .is_ok()
            && socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .is_ok()
            && socket
                .write_all(&event.event_ordinal().to_be_bytes())
                .is_ok()
        {
            let _ = socket.read_exact(&mut [0]);
        }
    });
}

pub(super) async fn contextual_reaction_persists_the_commit_time_cause_rank() -> TestResult<()> {
    check_cause_change(CauseChange::EarlierAnchor).await?;
    check_cause_change(CauseChange::Trigger).await?;
    check_cause_change(CauseChange::Ceiling).await?;
    check_cause_change(CauseChange::Relationship { hardened: false }).await?;
    check_cause_change(CauseChange::Relationship { hardened: true }).await
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum CauseChange {
    EarlierAnchor,
    Trigger,
    Ceiling,
    Relationship { hardened: bool },
}

async fn check_cause_change(case: CauseChange) -> TestResult<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut h = if let CauseChange::Relationship { hardened } = case {
        let contract = CONTRACT_SOURCE
            .replace("    root EventDoc\n", "    root EventDoc\n    child EventDocGrant\n")
            .replace("  row policy EventDocAccess on EventDoc {\n    allow read when owner_id == principal.id",
                "  row policy EventDocAccess on EventDoc {\n    allow read when owner_id == principal.id || exists EventDocGrant.by_doc(org_id, doc_id)")
            .replace("  event DocRecorded {", &format!("{EVENT_GRANT_SOURCE}\n  event DocRecorded {{"));
        Harness::boot_with_contract("rank-relationship", RPC_TIMEOUT, contract, hardened).await?
    } else {
        Harness::boot("rank-at-commit").await?
    };
    let caller = h.issue_capability(CALLER_C, 0x21, true, 10).await?;
    let writer = h
        .issue_capability(OTHER_PRINCIPAL, 0x22, true, 65_535)
        .await?;
    let org = 258;
    let (events, stored_ordinal, rank, hide_id) = match case {
        CauseChange::EarlierAnchor => (vec![(1, CALLER_C, 10), (2, CALLER_C, 20)], 1, 1, 1),
        CauseChange::Relationship { .. } => {
            (vec![(1, CALLER_C, 10), (2, OTHER_PRINCIPAL, 20)], 1, 1, 1)
        }
        CauseChange::Trigger => (vec![(1, CALLER_C, 10), (2, CALLER_C, 20)], 1, 1, 2),
        CauseChange::Ceiling => {
            let mut events = (0..EVENT_HIDDEN_CEILING - 1)
                .map(|i| (1_000 + i, OTHER_PRINCIPAL, 1))
                .collect::<Vec<_>>();
            events.push((2, CALLER_C, 20));
            (events, (EVENT_HIDDEN_CEILING - 1) as u32, 0, 2)
        }
    };
    let trigger = h
        .record_events(&caller, "rank-trigger", org, &events)
        .await?;
    if matches!(case, CauseChange::Relationship { .. }) {
        for start in (0..501).step_by(32) {
            let command = ApplicationCommand::new(
                "SeedEventDocGrants",
                Some(1),
                BTreeMap::from([
                    (
                        "request_key".to_owned(),
                        ApplicationValue::String(format!("grants-{start}")),
                    ),
                    ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org))),
                    ("doc_id".to_owned(), ApplicationValue::U64(2)),
                    (
                        "grant_ids".to_owned(),
                        ApplicationValue::List(
                            (start..(start + 32).min(501))
                                .map(ApplicationValue::U64)
                                .collect(),
                        ),
                    ),
                ]),
            )?;
            h.stable
                .execute_command(command, three_attempts(), &writer)
                .await?;
        }
    }
    let subscription = ApplicationEventConsumer::new(
        ApplicationReactiveOperation::new(
            h.reactive_module_hash,
            "DocSubscription",
            BTreeMap::from([("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org)))]),
        )?,
        "rank-worker",
    )?;
    if case != CauseChange::Ceiling {
        let first = h
            .stable
            .consume_contextual_subscription(&subscription, 0, &caller)
            .await?;
        let first_item = first.items.first().ok_or("missing first event")?;
        h.stable
            .acknowledge_contextual_item(&subscription, first_item, &caller)
            .await?;
    }
    let batch = h
        .stable
        .consume_contextual_subscription(&subscription, 0, &caller)
        .await?;
    let item = batch.items.first().ok_or("missing trigger event")?;
    assert_eq!(item.delivery.event.id.event_ordinal, rank);
    let reaction = item
        .available_reactions
        .iter()
        .find(|reaction| reaction.name == "followup")
        .ok_or("missing declared reaction")?;
    let listener = tokio::net::UnixListener::bind(h.temp.path.join(LEASE_PROBE_SOCKET))?;
    let mut client = h.stable.clone();
    let command = record_followup_command(org)?;
    let hide = reassign_anchor(org, hide_id, "hide-anchor", OTHER_PRINCIPAL)?;
    let execute =
        client.execute_contextual_reaction(&subscription, reaction, command.clone(), &caller);
    let change_visibility = async {
        let (mut socket, _) =
            tokio::time::timeout(Duration::from_secs(6), listener.accept()).await??;
        let validated_rank =
            tokio::time::timeout(Duration::from_secs(6), socket.read_u32()).await??;
        assert_eq!(validated_rank, rank);
        // The reaction creates doc 3 by exact key; neither anchor is in its
        // command read set. Apply the visibility change after lease admission.
        let change = h
            .stable
            .execute_command(hide, three_attempts(), &writer)
            .await?
            .commit_sequence
            .ok_or("missing visibility change commit")?;
        socket.write_all(&[1]).await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(change)
    };
    let (result, changed) = tokio::join!(execute, change_visibility);
    let changed = changed?;
    let committed = if case == CauseChange::Ceiling {
        let error = result.expect_err("the writer must not commit past the hidden ceiling");
        assert!(error_mentions_hidden_work_ceiling(&error), "{error:?}");
        None
    } else {
        let result = result?;
        let committed = result.commit_sequence.ok_or("missing reaction commit")?;
        assert!(!result.replayed);
        assert!(trigger < changed && changed < committed);
        Some(committed)
    };

    // Make both anchors visible again (or restore the only admitted event at
    // the ceiling). Replay must not remap a stored rank or a withheld cause.
    h.stable
        .execute_command(
            reassign_anchor(org, hide_id, "restore-anchor", CALLER_C)?,
            three_attempts(),
            &writer,
        )
        .await?;
    let retry = client
        .execute_contextual_reaction(&subscription, reaction, command, &caller)
        .await?;
    assert_eq!(retry.replayed, committed.is_some());
    if let Some(committed) = committed {
        assert_eq!(retry.commit_sequence, Some(committed));
    }
    let committed = retry.commit_sequence.ok_or("missing committed outcome")?;
    check_stored_contextual_cause(
        &mut h,
        CommitSequence::new(committed).ok_or("invalid reaction sequence")?,
        CommitSequence::new(trigger).ok_or("invalid trigger sequence")?,
        stored_ordinal,
        (case != CauseChange::Trigger).then_some(0),
    )
}

fn reassign_anchor(
    org: u16,
    doc: u64,
    request: &str,
    owner: &str,
) -> TestResult<ApplicationCommand> {
    Ok(ApplicationCommand::new(
        "ReassignEventDoc",
        Some(1),
        BTreeMap::from([
            (
                "request_key".to_owned(),
                ApplicationValue::String(request.to_owned()),
            ),
            ("org_id".to_owned(), ApplicationValue::Uuid(org_uuid(org))),
            ("doc_id".to_owned(), ApplicationValue::U64(doc)),
            (
                "new_owner_id".to_owned(),
                ApplicationValue::Uuid(ApplicationUuid::from_text(owner)?),
            ),
        ]),
    )?)
}
