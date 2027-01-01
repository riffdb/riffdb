//! `OBL-0450-1`: Through a real `riffdbd` (`Group` / `Standard` durability),
//! zero-copy borrowed covered-index scans, composite-overlay streaming merges,
//! authoritative-only query snapshots, and direct streaming covered-index
//! operational aggregates preserve exact query results, continuations,
//! dynamic filter differentiation, cross-tenant freshness, and immediate
//! same-partition write invalidation across both live overlay and restart
//! (`ADR-0450`).

use std::collections::BTreeMap;

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationUuid, ApplicationValue, NamedQuery,
    QueryOptions, StableApplicationClient,
};

use super::*;

const STREAMING_COVERED_CONTRACT: &str = r#"
contract StreamingCoveredBoundary version 1 {
  entity BillingInvoice {
    key (org_id: uuid, invoice_id: string<32>)
    field status: string<32>
    field amount: money<USD>
    field discount: decimal<12, 2>
    field seats: optional<i64>
    field is_enterprise: bool
    field auto_pay: optional<bool>
    field issued_at: timestamp
    index by_org_issued_covering (org_id, issued_at, invoice_id)
      cover (amount, discount, seats, status, is_enterprise, auto_pay)
  }

  entity SlaTask {
    key (org_id: uuid, task_id: string<32>)
    field severity: string<32>
    field environment: string<32>
    field title: string<128>
    field duration_ms: i64
    field completed_at: timestamp
    index by_org_completed (org_id, completed_at, task_id)
      cover (severity, environment, title, duration_ms)
  }

  aggregate BillingInvoices {
    root BillingInvoice
    partition_by org_id
    conflict_key (org_id, invoice_id)
  }

  aggregate SlaTasks {
    root SlaTask
    partition_by org_id
    conflict_key (org_id, task_id)
  }

  command SeedBillingInvoice {
    input idempotency_key: string<128>
    input org_id: uuid
    input invoice_id: string<32>
    input status: string<32>
    input amount: money<USD>
    input discount: decimal<12, 2>
    input seats: optional<i64>
    input is_enterprise: bool
    input auto_pay: optional<bool>
    input issued_at: timestamp
    idempotency_key idempotency_key
    create BillingInvoice(org_id, invoice_id) as inv
      else InvoiceExists { invoice_id: invoice_id }
    set inv.status = status
    set inv.amount = amount
    set inv.discount = discount
    set inv.seats = seats
    set inv.is_enterprise = is_enterprise
    set inv.auto_pay = auto_pay
    set inv.issued_at = issued_at
    return Created { invoice_id: invoice_id }
  }

  command SeedSlaTask {
    input idempotency_key: string<128>
    input org_id: uuid
    input task_id: string<32>
    input severity: string<32>
    input environment: string<32>
    input title: string<128>
    input duration_ms: i64
    input completed_at: timestamp
    idempotency_key idempotency_key
    create SlaTask(org_id, task_id) as t
      else TaskExists { task_id: task_id }
    set t.severity = severity
    set t.environment = environment
    set t.title = title
    set t.duration_ms = duration_ms
    set t.completed_at = completed_at
    return Created { task_id: task_id }
  }
}
"#;

const QUERY_BILLING_KPI: &str = r#"
query BillingKpiWindow(
    $org_id: BillingInvoice.org_id,
    $window_start: BillingInvoice.issued_at,
    $window_end: BillingInvoice.issued_at
) {
    many invoices from BillingInvoice
        where org_id == $org_id
          && issued_at >= $window_start
          && issued_at <= $window_end
        order by issued_at desc, invoice_id desc
        take 8

    aggregate summary from invoices {
        count() as invoice_count
        count() where status == "paid" as paid_count
        count() where status == "overdue" as overdue_count
        sum(amount) as gross_revenue
        sum(amount) where status == "paid" as paid_revenue
        sum(discount) where status == "paid" as discount_total
        sum(seats) where status == "paid" as paid_seats_total
        count() where status == "paid" && seats != null as paid_seats_count
        any(is_enterprise) where status == "overdue" as has_overdue_enterprise
        all(auto_pay) where status == "paid" as all_paid_autopay
    }

    return Found {
        summary: summary {
            invoice_count
            paid_count
            overdue_count
            gross_revenue
            paid_revenue
            discount_total
            paid_seats_total
            paid_seats_count
            has_overdue_enterprise
            all_paid_autopay
        }
    }
    outcomes Found
}
"#;

const QUERY_BILLING_ROWS: &str = r#"
query BillingCoveredRows(
    $org_id: BillingInvoice.org_id,
    $window_start: BillingInvoice.issued_at,
    $window_end: BillingInvoice.issued_at,
    $after: Cursor?
) {
    many invoices from BillingInvoice
        where org_id == $org_id
          && issued_at >= $window_start
          && issued_at <= $window_end
        order by issued_at desc, invoice_id desc
        take 4 after $after

    return Found {
        invoices: invoices {
            invoice_id
            status
            amount
        }
    }
    outcomes Found
}
"#;

const QUERY_SLA_QUANTILES: &str = r#"
query SlaQuantilesWindow(
    $org_id: SlaTask.org_id,
    $window_start: SlaTask.completed_at,
    $window_end: SlaTask.completed_at,
    $breach_threshold_ms: SlaTask.duration_ms
) {
    many tasks from SlaTask
        where org_id == $org_id
          && completed_at >= $window_start
          && completed_at <= $window_end
        order by completed_at desc, task_id desc
        take 8

    aggregate sla_by_severity from tasks {
        group by severity
        count() as sample_count
        count() where duration_ms >= $breach_threshold_ms as breach_count
        median(duration_ms) as p50_ms
        p90(duration_ms) as p90_ms
        p95(duration_ms) as p95_ms
        p99(duration_ms) as p99_ms
        stddev(duration_ms) as stddev_ms
        first(title) as latest_title
        last(title) as oldest_title
        collect_distinct(environment) as environments
        order by p99_ms desc, severity asc
        take 8
    }

    return Found {
        sla_by_severity: sla_by_severity {
            severity
            sample_count
            breach_count
            p50_ms
            p90_ms
            p95_ms
            p99_ms
            stddev_ms
            latest_title
            oldest_title
            environments
        }
    }
    outcomes Found
}
"#;

const QUERY_SLA_QUANTILES_TOP_ONE: &str = r#"
query SlaQuantilesTopOne(
    $org_id: SlaTask.org_id,
    $window_start: SlaTask.completed_at,
    $window_end: SlaTask.completed_at
) {
    many tasks from SlaTask
        where org_id == $org_id
          && completed_at >= $window_start
          && completed_at <= $window_end
        order by completed_at desc, task_id desc
        take 8

    aggregate sla_by_severity from tasks {
        group by severity
        count() as sample_count
        p99(duration_ms) as p99_ms
        order by p99_ms desc, severity asc
        take 1
    }

    return Found {
        sla_by_severity: sla_by_severity {
            severity
            sample_count
            p99_ms
        }
    }
    outcomes Found
}
"#;

fn minimal_twos_complement(value: i64) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0usize;
    while start + 1 < bytes.len() {
        let sign_extended = (bytes[start] == 0x00 && (bytes[start + 1] & 0x80) == 0)
            || (bytes[start] == 0xff && (bytes[start + 1] & 0x80) != 0);
        if sign_extended {
            start += 1;
        } else {
            break;
        }
    }
    bytes[start..].to_vec()
}

fn ts(seconds: i64) -> ApplicationValue {
    ApplicationValue::Timestamp { seconds, nanos: 0 }
}

fn usd(cents: i64) -> ApplicationValue {
    ApplicationValue::Money {
        currency: "USD".to_owned(),
        amount: Box::new(ApplicationValue::Decimal {
            coefficient_twos_complement: minimal_twos_complement(cents),
            scale: 2,
            precision: Some(38),
        }),
    }
}

fn dec12(cents: i64) -> ApplicationValue {
    ApplicationValue::Decimal {
        coefficient_twos_complement: minimal_twos_complement(cents),
        scale: 2,
        precision: Some(12),
    }
}

fn decode_decimal_or_money_i128(value: &ApplicationValue) -> i128 {
    let decimal = match value {
        ApplicationValue::Money { amount, .. } => amount.as_ref(),
        other => other,
    };
    let ApplicationValue::Decimal {
        coefficient_twos_complement,
        ..
    } = decimal
    else {
        panic!("expected Decimal or Money value, got {value:?}");
    };
    let sign_byte = if coefficient_twos_complement
        .first()
        .is_some_and(|b| (b & 0x80) != 0)
    {
        0xff
    } else {
        0x00
    };
    let mut padded = [sign_byte; 16];
    let offset = 16 - coefficient_twos_complement.len();
    padded[offset..].copy_from_slice(coefficient_twos_complement);
    i128::from_be_bytes(padded)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn streaming_covered_aggregates_preserve_exact_results_continuations_and_partition_invalidation()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, mut client, admin) =
        bootstrap_contract_process(&temporary, STREAMING_COVERED_CONTRACT).await?;
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?;
    let mut stable = StableApplicationClient::connect(endpoint.clone()).await?;
    let bundle = riffdb_contract_compiler::compile_contract_source(STREAMING_COVERED_CONTRACT)?;
    let lineage = bundle.lineage().as_str().to_owned();

    let deployed = client
        .deploy_query_module(
            app_v1::DeployQueryModuleRequest {
                request_id: fresh_request_id_bytes()?,
                contract: Some(app_v1::ContractSelector {
                    lineage: lineage.clone(),
                    version: 1,
                    bundle_hash: bundle.bundle_hash().as_bytes().to_vec(),
                }),
                module_name: "streaming_covered_boundary".into(),
                module_version: 1,
                queries: vec![
                    app_v1::NamedQuerySource {
                        name: "BillingCoveredRows".into(),
                        source: QUERY_BILLING_ROWS.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "BillingKpiWindow".into(),
                        source: QUERY_BILLING_KPI.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "SlaQuantilesTopOne".into(),
                        source: QUERY_SLA_QUANTILES_TOP_ONE.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "SlaQuantilesWindow".into(),
                        source: QUERY_SLA_QUANTILES.into(),
                    },
                ],
                expected_active: Some(
                    app_v1::deploy_query_module_request::ExpectedActive::AbsentActive(true),
                ),
            },
            &admin,
        )
        .await
        .expect("deploy_query_module");
    assert_eq!(
        deployed.outcome,
        app_v1::QueryModuleDeploymentOutcome::Activated as i32
    );
    let module_hash: [u8; 32] = deployed
        .module
        .expect("activated query module")
        .module_hash
        .try_into()
        .expect("32-byte module hash");

    let field_visibility = bundle
        .schema()
        .entities()
        .iter()
        .map(|entity| {
            let mut field_ids: Vec<u32> = entity
                .record()
                .fields()
                .iter()
                .map(|field| field.id().get())
                .collect();
            field_ids.sort_unstable();
            v1::EntityFieldVisibility {
                contract_lineage: lineage.clone(),
                entity_type_id: entity.id().get(),
                field_ids,
                secret_field_ids: Vec::new(),
            }
        })
        .collect();
    let reader_grant = v1::CapabilityGrant {
        tenant_scope: Some(v1::TenantScope {
            scope: Some(v1::tenant_scope::Scope::Global(v1::Unit {})),
        }),
        partition_scope: Some(v1::PartitionScope {
            scope: Some(v1::partition_scope::Scope::All(v1::Unit {})),
        }),
        permissions: riffdb_client_rust::canonicalize_capability_permissions(
            [
                "BillingCoveredRows",
                "BillingKpiWindow",
                "SlaQuantilesWindow",
                "SlaQuantilesTopOne",
            ]
            .into_iter()
            .map(|query_name| v1::CapabilityPermission {
                permission: Some(v1::capability_permission::Permission::ExecuteNamedQuery(
                    v1::NamedQueryPermission {
                        contract_lineage: lineage.clone(),
                        query_module_hash: module_hash.to_vec(),
                        query_name: query_name.to_owned(),
                    },
                )),
            })
            .chain(std::iter::once(v1::CapabilityPermission {
                permission: Some(
                    v1::capability_permission::Permission::ApplicationRoleIdentity(vec![0x50; 32]),
                ),
            }))
            .collect(),
        )?,
        field_visibility,
        max_scan_rows: 1_000,
        ..Default::default()
    };
    let created_reader = client
        .create_capability(
            v1::CreateCapabilityRequest {
                request_id: fresh_request_id_bytes()?,
                mode: v1::CapabilityCreateMode::Normal as i32,
                capability_id: generate_capability_id()?.as_bytes().to_vec(),
                principal_id: "018f0000-0000-7000-8000-000000000450".to_owned(),
                actor_kind: v1::ActorKind::Service as i32,
                requested_lifetime_seconds: 3600,
                audiences: vec![AUDIENCE.to_owned()],
                grant: Some(reader_grant),
                rotates_capability_id: None,
            },
            &admin,
        )
        .await?;
    let reader = normal_capability_metadata(created_reader)?;

    let org_a = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0xA5; 16]));
    let org_b = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0xB6; 16]));
    let base_ts = 1_700_000_000_i64;
    let mut last_head = 0_u64;

    // Seed 10 BillingInvoice rows for org_a (> take 8 so we verify exact
    // over-limit truncation to the 8 newest rows: indices 2..=9).
    for i in 0..10_i64 {
        let status = if i % 3 == 0 {
            "overdue"
        } else if i % 2 == 0 {
            "paid"
        } else {
            "draft"
        };
        let seats = if i % 4 == 0 {
            ApplicationValue::Null
        } else {
            ApplicationValue::I64(10 + i)
        };
        let res = stable
            .execute_command(
                ApplicationCommand::new(
                    "SeedBillingInvoice",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("inv-a-{i}")),
                        ),
                        ("org_id".into(), org_a.clone()),
                        (
                            "invoice_id".into(),
                            ApplicationValue::String(format!("inv-{i:02}")),
                        ),
                        ("status".into(), ApplicationValue::String(status.into())),
                        ("amount".into(), usd((i + 1) * 1_000)),
                        ("discount".into(), dec12(i * 100)),
                        ("seats".into(), seats),
                        ("is_enterprise".into(), ApplicationValue::Bool(i == 6)),
                        ("auto_pay".into(), ApplicationValue::Bool(true)),
                        ("issued_at".into(), ts(base_ts + i * 3_600)),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await?;
        last_head = res.commit_sequence.expect("commit seq");
    }

    // Seed 10 SlaTask rows for org_a (> take 8 so newest 8 rows: indices 2..=9).
    for i in 0..10_i64 {
        let severity = if i % 2 == 0 { "critical" } else { "high" };
        let env = if i % 3 == 0 { "prod-us" } else { "prod-eu" };
        let duration_ms = 100 * (i + 1);
        let res = stable
            .execute_command(
                ApplicationCommand::new(
                    "SeedSlaTask",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("task-a-{i}")),
                        ),
                        ("org_id".into(), org_a.clone()),
                        (
                            "task_id".into(),
                            ApplicationValue::String(format!("task-{i:02}")),
                        ),
                        ("severity".into(), ApplicationValue::String(severity.into())),
                        ("environment".into(), ApplicationValue::String(env.into())),
                        (
                            "title".into(),
                            ApplicationValue::String(format!("Task {i:02}")),
                        ),
                        ("duration_ms".into(), ApplicationValue::I64(duration_ms)),
                        ("completed_at".into(), ts(base_ts + i * 300)),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await?;
        last_head = res.commit_sequence.expect("commit seq");
    }

    let make_kpi = |start: i64, end: i64| -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Exact {
                lineage: lineage.clone(),
                version: 1,
                bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
            },
            "BillingKpiWindow",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                ("window_start".into(), ts(start)),
                ("window_end".into(), ts(end)),
            ]),
            None,
        )?)
    };

    let make_sla = |start: i64, end: i64, threshold: i64| -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Exact {
                lineage: lineage.clone(),
                version: 1,
                bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
            },
            "SlaQuantilesWindow",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                ("window_start".into(), ts(start)),
                ("window_end".into(), ts(end)),
                (
                    "breach_threshold_ms".into(),
                    ApplicationValue::I64(threshold),
                ),
            ]),
            None,
        )?)
    };

    let make_sla_top_one = || -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Exact {
                lineage: lineage.clone(),
                version: 1,
                bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
            },
            "SlaQuantilesTopOne",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                ("window_start".into(), ts(base_ts)),
                ("window_end".into(), ts(base_ts + 20 * 300)),
            ]),
            None,
        )?)
    };

    let make_rows = |cursor: Option<String>| -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Exact {
                lineage: lineage.clone(),
                version: 1,
                bundle_hash: Some(*bundle.bundle_hash().as_bytes()),
            },
            "BillingCoveredRows",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                ("window_start".into(), ts(base_ts)),
                ("window_end".into(), ts(base_ts + 20 * 3_600)),
                ("after".into(), ApplicationValue::Null),
            ]),
            cursor,
        )?)
    };

    // 1. Over-limit BillingKpiWindow (10 rows in window, take 8 -> rows 9..=2).
    // Rows 2..=9:
    //   status: 2=paid, 3=overdue, 4=paid, 5=draft, 6=overdue(ent=true), 7=draft, 8=paid, 9=overdue
    //   paid_count = 3 (i=2,4,8); overdue_count = 3 (i=3,6,9)
    //   gross_revenue = sum_{i=2..=9} (i+1)*1000 = (3+4+5+6+7+8+9+10)*1000 = 52_000
    //   paid_revenue = (3+5+9)*1000 = 17_000
    //   discount_total (paid) = (2+4+8)*100 = 1_400
    //   paid_seats (i=2 => 12, i=4 => null, i=8 => null) => total=12, count=1
    let kpi_full = stable
        .execute_named_query(
            make_kpi(base_ts, base_ts + 20 * 3_600)?
                .with_options(QueryOptions::new().read_after_commit(last_head))?,
            &reader,
        )
        .await?;
    let summary = &kpi_full.fields["summary"].records[0].fields;
    assert_eq!(
        summary.get("invoice_count"),
        Some(&ApplicationValue::U64(8))
    );
    assert_eq!(summary.get("paid_count"), Some(&ApplicationValue::U64(3)));
    assert_eq!(
        summary.get("overdue_count"),
        Some(&ApplicationValue::U64(3))
    );
    assert_eq!(
        decode_decimal_or_money_i128(&summary["gross_revenue"]),
        52_000
    );
    assert_eq!(
        decode_decimal_or_money_i128(&summary["paid_revenue"]),
        17_000
    );
    assert_eq!(
        decode_decimal_or_money_i128(&summary["discount_total"]),
        1_400
    );
    assert_eq!(
        decode_decimal_or_money_i128(&summary["paid_seats_total"]),
        12
    );
    assert_eq!(
        summary.get("paid_seats_count"),
        Some(&ApplicationValue::U64(1))
    );
    assert_eq!(
        summary.get("has_overdue_enterprise"),
        Some(&ApplicationValue::Bool(true))
    );
    assert_eq!(
        summary.get("all_paid_autopay"),
        Some(&ApplicationValue::Bool(true))
    );

    // 2. Empty window returns 0 counts and 0 sums cleanly.
    let kpi_empty = stable
        .execute_named_query(
            make_kpi(base_ts + 500 * 3_600, base_ts + 600 * 3_600)?,
            &reader,
        )
        .await?;
    let empty_summary = &kpi_empty.fields["summary"].records[0].fields;
    assert_eq!(
        empty_summary.get("invoice_count"),
        Some(&ApplicationValue::U64(0))
    );
    assert_eq!(
        decode_decimal_or_money_i128(&empty_summary["gross_revenue"]),
        0
    );

    // 3. Grouped SlaQuantilesWindow (rows 9..=2):
    //   high: i=9(1000), 7(800), 5(600), 3(400) -> p99=1000, p50=600, latest="Task 09", oldest="Task 03"
    //   critical: i=8(900), 6(700), 4(500), 2(300) -> p99=900, p50=500, latest="Task 08", oldest="Task 02"
    //   order by p99_ms desc => [high, critical]
    let sla_lo = stable
        .execute_named_query(make_sla(base_ts, base_ts + 20 * 300, 700)?, &reader)
        .await?;
    let sla_rows = &sla_lo.fields["sla_by_severity"].records;
    assert_eq!(sla_rows.len(), 2);
    assert_eq!(
        sla_rows[0].fields.get("severity"),
        Some(&ApplicationValue::String("high".into()))
    );
    assert_eq!(
        sla_rows[0].fields.get("sample_count"),
        Some(&ApplicationValue::U64(4))
    );
    assert_eq!(
        sla_rows[0].fields.get("breach_count"),
        Some(&ApplicationValue::U64(2))
    );
    assert_eq!(
        sla_rows[0].fields.get("p50_ms"),
        Some(&ApplicationValue::I64(600))
    );
    assert_eq!(
        sla_rows[0].fields.get("p99_ms"),
        Some(&ApplicationValue::I64(1_000))
    );
    assert_eq!(
        sla_rows[0].fields.get("latest_title"),
        Some(&ApplicationValue::String("Task 09".into()))
    );
    assert_eq!(
        sla_rows[0].fields.get("oldest_title"),
        Some(&ApplicationValue::String("Task 03".into()))
    );

    // Changing only $breach_threshold_ms MUST NOT collide in the aggregate cache.
    let sla_hi = stable
        .execute_named_query(make_sla(base_ts, base_ts + 20 * 300, 950)?, &reader)
        .await?;
    assert_eq!(
        sla_hi.fields["sla_by_severity"].records[0]
            .fields
            .get("breach_count"),
        Some(&ApplicationValue::U64(1))
    );

    // 3b. Grouped streaming aggregate top-K group truncation (`take 1` over 2 groups)
    // and over-limit continuation presence (`10 tasks > take 8`).
    let sla_top = stable
        .execute_named_query(make_sla_top_one()?, &reader)
        .await?;
    let top_rows = &sla_top.fields["sla_by_severity"].records;
    assert_eq!(top_rows.len(), 1);
    assert_eq!(
        top_rows[0].fields.get("severity"),
        Some(&ApplicationValue::String("high".into()))
    );
    assert_eq!(
        top_rows[0].fields.get("sample_count"),
        Some(&ApplicationValue::U64(4))
    );
    assert_eq!(
        top_rows[0].fields.get("p99_ms"),
        Some(&ApplicationValue::I64(1_000))
    );
    assert!(
        sla_top.next_cursor.is_some(),
        "over-limit aggregate input scan (10 > take 8) must preserve continuation cursor"
    );

    // 4. Non-aggregate covered scan multi-page continuation (take 4 over 10 rows).
    let rows_p1 = stable
        .execute_named_query(make_rows(None)?, &reader)
        .await?;
    let p1_ids: Vec<_> = rows_p1.fields["invoices"]
        .records
        .iter()
        .map(|r| r.fields.get("invoice_id"))
        .collect();
    assert_eq!(
        p1_ids,
        vec![
            Some(&ApplicationValue::String("inv-09".into())),
            Some(&ApplicationValue::String("inv-08".into())),
            Some(&ApplicationValue::String("inv-07".into())),
            Some(&ApplicationValue::String("inv-06".into())),
        ]
    );
    let rows_c1 = rows_p1
        .next_cursor
        .clone()
        .expect("covered scan page 1 must return continuation cursor");
    let rows_p2 = stable
        .execute_named_query(make_rows(Some(rows_c1))?, &reader)
        .await?;
    let p2_ids: Vec<_> = rows_p2.fields["invoices"]
        .records
        .iter()
        .map(|r| r.fields.get("invoice_id"))
        .collect();
    assert_eq!(
        p2_ids,
        vec![
            Some(&ApplicationValue::String("inv-05".into())),
            Some(&ApplicationValue::String("inv-04".into())),
            Some(&ApplicationValue::String("inv-03".into())),
            Some(&ApplicationValue::String("inv-02".into())),
        ]
    );
    let rows_c2 = rows_p2
        .next_cursor
        .clone()
        .expect("covered scan page 2 must return continuation cursor");
    let rows_p3 = stable
        .execute_named_query(make_rows(Some(rows_c2))?, &reader)
        .await?;
    let p3_ids: Vec<_> = rows_p3.fields["invoices"]
        .records
        .iter()
        .map(|r| r.fields.get("invoice_id"))
        .collect();
    assert_eq!(
        p3_ids,
        vec![
            Some(&ApplicationValue::String("inv-01".into())),
            Some(&ApplicationValue::String("inv-00".into())),
        ]
    );
    assert!(
        rows_p3.next_cursor.is_none(),
        "covered scan final page must not return a continuation cursor"
    );

    // 5. Cross-tenant write to org_b leaves org_a results accurate (warm cache hit
    //    with fresh head), while same-tenant write to org_a invalidates immediately.
    let bg_write = stable
        .execute_command(
            ApplicationCommand::new(
                "SeedBillingInvoice",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("inv-b-0".into()),
                    ),
                    ("org_id".into(), org_b),
                    (
                        "invoice_id".into(),
                        ApplicationValue::String("inv-b-00".into()),
                    ),
                    ("status".into(), ApplicationValue::String("paid".into())),
                    ("amount".into(), usd(99_000)),
                    ("discount".into(), dec12(0)),
                    ("seats".into(), ApplicationValue::I64(50)),
                    ("is_enterprise".into(), ApplicationValue::Bool(true)),
                    ("auto_pay".into(), ApplicationValue::Bool(true)),
                    ("issued_at".into(), ts(base_ts + 12 * 3_600)),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    let bg_head = bg_write.commit_sequence.expect("bg head");
    let kpi_after_bg = stable
        .execute_named_query(
            make_kpi(base_ts, base_ts + 20 * 3_600)?
                .with_options(QueryOptions::new().read_after_commit(bg_head))?,
            &reader,
        )
        .await?;
    assert!(
        kpi_after_bg.application_head >= bg_head,
        "warm covered-aggregate cache hit must stamp live application_head ({} < {bg_head})",
        kpi_after_bg.application_head
    );
    assert_eq!(
        decode_decimal_or_money_i128(
            &kpi_after_bg.fields["summary"].records[0].fields["gross_revenue"]
        ),
        52_000
    );

    // Same-tenant write (inv-10 with amount 20_000) shifts the top-8 window to 3..=10:
    // gross_revenue = 52_000 - 3_000 (i=2 dropped) + 20_000 (i=10 added) = 69_000.
    let same_write = stable
        .execute_command(
            ApplicationCommand::new(
                "SeedBillingInvoice",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("inv-a-10".into()),
                    ),
                    ("org_id".into(), org_a.clone()),
                    (
                        "invoice_id".into(),
                        ApplicationValue::String("inv-10".into()),
                    ),
                    ("status".into(), ApplicationValue::String("paid".into())),
                    ("amount".into(), usd(20_000)),
                    ("discount".into(), dec12(500)),
                    ("seats".into(), ApplicationValue::I64(25)),
                    ("is_enterprise".into(), ApplicationValue::Bool(false)),
                    ("auto_pay".into(), ApplicationValue::Bool(true)),
                    ("issued_at".into(), ts(base_ts + 10 * 3_600)),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    let same_head = same_write.commit_sequence.expect("same head");
    let kpi_after_same = stable
        .execute_named_query(
            make_kpi(base_ts, base_ts + 20 * 3_600)?
                .with_options(QueryOptions::new().read_after_commit(same_head))?,
            &reader,
        )
        .await?;
    assert!(
        kpi_after_same.application_head >= same_head,
        "post-invalidation query must observe at least same_head ({} < {same_head})",
        kpi_after_same.application_head
    );
    assert_eq!(
        decode_decimal_or_money_i128(
            &kpi_after_same.fields["summary"].records[0].fields["gross_revenue"]
        ),
        69_000
    );

    // 6. Restart riffdbd and verify identical streaming results from flushed redb.
    drop(client);
    drop(stable);
    process.shutdown_cleanly()?;
    let mut restarted = ServerProcess::spawn(
        &temporary.path().join("riffdb.redb"),
        &temporary.path().join("capability.keys"),
        &temporary.path().join("idempotency.keys"),
    )?;
    let restart_address = restarted.wait_for_ready_address()?;
    let mut stable_after_restart = StableApplicationClient::connect(Endpoint::from_shared(
        format!("http://{restart_address}"),
    )?)
    .await?;
    let kpi_after_restart = stable_after_restart
        .execute_named_query(make_kpi(base_ts, base_ts + 20 * 3_600)?, &reader)
        .await?;
    assert_eq!(
        decode_decimal_or_money_i128(
            &kpi_after_restart.fields["summary"].records[0].fields["gross_revenue"]
        ),
        69_000
    );
    let sla_after_restart = stable_after_restart
        .execute_named_query(make_sla(base_ts, base_ts + 20 * 300, 700)?, &reader)
        .await?;
    assert_eq!(sla_after_restart.fields, sla_lo.fields);

    drop(stable_after_restart);
    restarted.shutdown_cleanly()?;
    Ok(())
}
