//! `OBL-0449-2`: Through a real `riffdbd` (`Group` / `Standard` durability),
//! continuous durable writes to an unrelated tenant organization (`org_b`) do
//! not invalidate or livelock FTS, trigram regex, HNSW vector top-K join, or
//! covered `Money` aggregate reads against `org_a`, while durable writes to
//! `org_a` itself immediately invalidate and become visible (`ADR-0449`).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use riffdb_client_rust::{
    ApplicationCommand, ApplicationContract, ApplicationUuid, ApplicationValue, NamedQuery,
    QueryOptions, StableApplicationClient,
};
use riffdb_types::CanonicalVector;

use super::*;

const CROSS_TENANT_CONTRACT: &str = r#"
contract CrossTenantIsolation version 1 {
  entity SearchDoc {
    key (org_id: uuid, doc_id: u64)
    field project_id: string<32>
    field body: string<512>
    vector_field embedding(3, cosine, (body), staleness_slo 60, model "iso-3", current_version "v1", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, ann_threshold 64, recall_target_bps 9500)
    index by_org_doc (org_id, doc_id) cover (project_id)
    text_index search((body weight 10), analyzer english_stem_v2, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 1000, max_results 200)
  }

  entity DocProject {
    key (org_id: uuid, doc_id: u64, project_id: string<32>)
    field tier: string<32>
    index by_org_doc_project (org_id, doc_id, project_id) cover (tier)
    reference doc (org_id, doc_id) -> SearchDoc(org_id, doc_id)
  }

  entity ServiceLog {
    key (org_id: uuid, log_id: u64)
    field line: string<256>
    index by_org_log (org_id, log_id)
    pattern_index by_line_pattern(
      line, profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike, matches_regex),
      max_source_bytes 256, max_matched_bytes 2048, max_rows 500,
      max_total_matched_bytes 16777216, max_grams_per_row 256,
      max_distinct_grams 65535, max_postings 262144, max_postings_bytes 16777216,
      max_pattern_bytes 256, max_pattern_atoms 128, max_candidates 500,
      max_verification_bytes 16777216, max_results 200, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
  }

  entity BillingInvoice {
    key (org_id: uuid, invoice_id: string<32>)
    field status: string<32>
    field amount: money<USD>
    field issued_at: timestamp
    index by_org_issued_covering (org_id, issued_at, invoice_id) cover (amount, status)
  }

  aggregate SearchDocs {
    root SearchDoc
    partition_by org_id
    conflict_key (org_id, doc_id)
  }

  aggregate DocProjects {
    root DocProject
    partition_by org_id
    conflict_key (org_id, doc_id, project_id)
  }

  aggregate ServiceLogs {
    root ServiceLog
    partition_by org_id
    conflict_key (org_id, log_id)
  }

  aggregate BillingInvoices {
    root BillingInvoice
    partition_by org_id
    conflict_key (org_id, invoice_id)
  }

  command SeedSearchDoc {
    input idempotency_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input project_id: string<32>
    input body: string<512>
    input embedding: vector<3>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key idempotency_key
    create SearchDoc(org_id, doc_id) as d
      else DocExists { doc_id: doc_id }
    set d.project_id = project_id
    set d.body = body
    embed d.embedding = embedding from (submitted_model, submitted_version)
    return Created { doc_id: doc_id }
  }

  command SeedDocProject {
    input idempotency_key: string<128>
    input org_id: uuid
    input doc_id: u64
    input project_id: string<32>
    input tier: string<32>
    idempotency_key idempotency_key
    read SearchDoc(org_id, doc_id) as _doc else MissingDoc { doc_id: doc_id }
    create DocProject(org_id, doc_id, project_id) as p
      else ProjectExists { project_id: project_id }
    set p.tier = tier
    return Created { project_id: project_id }
  }

  command SeedServiceLog {
    input idempotency_key: string<128>
    input org_id: uuid
    input log_id: u64
    input line: string<256>
    idempotency_key idempotency_key
    create ServiceLog(org_id, log_id) as l
      else LogExists { log_id: log_id }
    set l.line = line
    return Created { log_id: log_id }
  }

  command SeedBillingInvoice {
    input idempotency_key: string<128>
    input org_id: uuid
    input invoice_id: string<32>
    input status: string<32>
    input amount: money<USD>
    input issued_at: timestamp
    idempotency_key idempotency_key
    create BillingInvoice(org_id, invoice_id) as inv
      else InvoiceExists { invoice_id: invoice_id }
    set inv.status = status
    set inv.amount = amount
    set inv.issued_at = issued_at
    return Created { invoice_id: invoice_id }
  }
}
"#;

const QUERY_VECTOR_JOIN: &str = r#"
query VectorTopkJoin($org_id: SearchDoc.org_id, $vec: SearchDoc.embedding) {
    source projected SearchDoc.embedding
    freshness causal inherit_session_commit true max_wait_ms 5000
    many docs from SearchDoc
        where org_id == $org_id
        nearest(embedding, $vec, 5)
    many projects from DocProject
        for each doc in docs
        where org_id == $org_id && doc_id == doc.doc_id
        order by project_id asc
        take 1 per doc
    return Found {
        docs: docs {
            doc_id
            project_id
            projects: projects { project_id tier }
        }
    }
    outcomes Found
}
"#;

const QUERY_FTS: &str = r#"
query FtsSearch(
    $org_id: SearchDoc.org_id,
    $query: SearchDoc.body,
    $limit: Limit<50> = 10,
    $offset: u64 = 0
) {
    many docs from SearchDoc
        where org_id == $org_id
        matching(search, conjunction, $query, riff_bm25_snippets_v1)
        order by doc_id asc
        take $limit offset $offset
    return Found {
        docs: docs {
            doc_id
            project_id
            body
        }
    }
    outcomes Found
}
"#;

const QUERY_REGEX: &str = r#"
query RegexLogs(
    $org_id: ServiceLog.org_id,
    $pattern: ServiceLog.line,
    $limit: Limit<50> = 50,
    $after: Cursor?
) {
    candidates matched_logs: ServiceLog.log_id
        from ServiceLog.log_id using by_line_pattern
            where org_id == $org_id
                && line matches_regex $pattern
        within 500
        else LimitExceeded
    many logs from ServiceLog
        where org_id == $org_id && log_id in matched_logs
        order by log_id asc
        take $limit after $after
        else LimitExceeded
    return Found {
        logs: logs {
            log_id
            line
        }
    }
    outcomes Found | LimitExceeded
}
"#;

const QUERY_BILLING: &str = r#"
query BillingSummary(
    $org_id: BillingInvoice.org_id,
    $window_start: BillingInvoice.issued_at,
    $window_end: BillingInvoice.issued_at
) {
    many invoices from BillingInvoice
        where org_id == $org_id
          && issued_at >= $window_start
          && issued_at <= $window_end
        order by issued_at desc, invoice_id desc
        take 240
    aggregate summary from invoices {
        count() as invoice_count
        sum(amount) as gross_revenue
    }
    return Found {
        summary: summary {
            invoice_count
            gross_revenue
        }
    }
    outcomes Found
}
"#;

fn usd(cents: i64) -> ApplicationValue {
    let bytes = i128::from(cents).to_be_bytes();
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
    ApplicationValue::Money {
        currency: "USD".into(),
        amount: Box::new(ApplicationValue::Decimal {
            coefficient_twos_complement: bytes[start..].to_vec(),
            scale: 2,
            precision: Some(38),
        }),
    }
}

fn ts(seconds: i64) -> ApplicationValue {
    ApplicationValue::Timestamp { seconds, nanos: 0 }
}

fn vec3(values: [f32; 3]) -> ApplicationValue {
    ApplicationValue::Vector(CanonicalVector::new(values.to_vec()).expect("valid vector"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_tenant_durable_writes_preserve_fts_regex_vector_and_covered_reads_while_same_tenant_invalidates()
-> TestResult<()> {
    let temporary = TemporaryDirectory::new()?;
    let (mut process, address, mut client, admin) =
        bootstrap_contract_process(&temporary, CROSS_TENANT_CONTRACT).await?;
    let endpoint = Endpoint::from_shared(format!("http://{address}"))?;
    let mut stable = StableApplicationClient::connect(endpoint.clone()).await?;
    let bundle = riffdb_contract_compiler::compile_contract_source(CROSS_TENANT_CONTRACT)?;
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
                module_name: "cross_tenant_isolation".into(),
                module_version: 1,
                queries: vec![
                    app_v1::NamedQuerySource {
                        name: "BillingSummary".into(),
                        source: QUERY_BILLING.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "FtsSearch".into(),
                        source: QUERY_FTS.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "RegexLogs".into(),
                        source: QUERY_REGEX.into(),
                    },
                    app_v1::NamedQuerySource {
                        name: "VectorTopkJoin".into(),
                        source: QUERY_VECTOR_JOIN.into(),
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

    // Grant explicit read capability for the 4 named queries.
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
            ["BillingSummary", "FtsSearch", "RegexLogs", "VectorTopkJoin"]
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
                        v1::capability_permission::Permission::ApplicationRoleIdentity(vec![
                            0x51;
                            32
                        ]),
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
                principal_id: "018f0000-0000-7000-8000-000000000449".to_owned(),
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

    let org_a = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0xA1; 16]));
    let org_b = ApplicationValue::Uuid(ApplicationUuid::from_bytes([0xB2; 16]));

    let mut seed_head = 0_u64;
    // Seed org_a with baseline doc, project, log, and invoice.
    for (idx, (org, body, emb, log_line, inv_id, cents)) in [
        (
            &org_a,
            "billing outage alert for tenant alpha",
            [1.0_f32, 0.0, 0.0],
            "ERR-401 alpha gateway timeout",
            "inv-a-1",
            10_000_i64,
        ),
        (
            &org_b,
            "shipping update for tenant beta",
            [0.0_f32, 1.0, 0.0],
            "INFO-200 beta healthy",
            "inv-b-0",
            5_000_i64,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let doc_id = (idx + 1) as u64;
        let project_id = format!("proj-{doc_id}");
        stable
            .execute_command(
                ApplicationCommand::new(
                    "SeedSearchDoc",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("doc-{doc_id}")),
                        ),
                        ("org_id".into(), org.clone()),
                        ("doc_id".into(), ApplicationValue::U64(doc_id)),
                        (
                            "project_id".into(),
                            ApplicationValue::String(project_id.clone()),
                        ),
                        ("body".into(), ApplicationValue::String(body.into())),
                        ("embedding".into(), vec3(emb)),
                        (
                            "submitted_model".into(),
                            ApplicationValue::String("iso-3".into()),
                        ),
                        (
                            "submitted_version".into(),
                            ApplicationValue::String("v1".into()),
                        ),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await
            .expect("SeedSearchDoc");
        stable
            .execute_command(
                ApplicationCommand::new(
                    "SeedDocProject",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("proj-{doc_id}")),
                        ),
                        ("org_id".into(), org.clone()),
                        ("doc_id".into(), ApplicationValue::U64(doc_id)),
                        ("project_id".into(), ApplicationValue::String(project_id)),
                        ("tier".into(), ApplicationValue::String("enterprise".into())),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await?;
        stable
            .execute_command(
                ApplicationCommand::new(
                    "SeedServiceLog",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("log-{doc_id}")),
                        ),
                        ("org_id".into(), org.clone()),
                        ("log_id".into(), ApplicationValue::U64(doc_id)),
                        ("line".into(), ApplicationValue::String(log_line.into())),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await?;
        let inv_res = stable
            .execute_command(
                ApplicationCommand::new(
                    "SeedBillingInvoice",
                    Some(1),
                    BTreeMap::from([
                        (
                            "idempotency_key".into(),
                            ApplicationValue::String(format!("inv-{inv_id}")),
                        ),
                        ("org_id".into(), org.clone()),
                        ("invoice_id".into(), ApplicationValue::String(inv_id.into())),
                        ("status".into(), ApplicationValue::String("paid".into())),
                        ("amount".into(), usd(cents)),
                        ("issued_at".into(), ts(1_700_000_100)),
                    ]),
                )?,
                one_attempt(),
                &admin,
            )
            .await?;
        seed_head = inv_res.commit_sequence.expect("seed commit sequence");
    }

    let _seed_head = seed_head;
    let vector_query = || -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Active,
            "VectorTopkJoin",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                ("vec".into(), vec3([1.0, 0.0, 0.0])),
            ]),
            None,
        )?)
    };
    let fts_query = || -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Active,
            "FtsSearch",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                ("query".into(), ApplicationValue::String("outage".into())),
                ("limit".into(), ApplicationValue::U64(10)),
                ("offset".into(), ApplicationValue::U64(0)),
            ]),
            None,
        )?)
    };
    let regex_query = || -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Active,
            "RegexLogs",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                (
                    "pattern".into(),
                    ApplicationValue::String("ERR-401.*timeout".into()),
                ),
                ("limit".into(), ApplicationValue::U64(50)),
                ("after".into(), ApplicationValue::Null),
            ]),
            None,
        )?)
    };
    let billing_query = || -> TestResult<NamedQuery> {
        Ok(NamedQuery::new(
            ApplicationContract::Active,
            "BillingSummary",
            Some(module_hash),
            BTreeMap::from([
                ("org_id".into(), org_a.clone()),
                ("window_start".into(), ts(1_700_000_000)),
                ("window_end".into(), ts(1_700_000_900)),
            ]),
            None,
        )?)
    };

    async fn wait_ready(
        stable: &mut StableApplicationClient,
        make_query: impl Fn() -> TestResult<NamedQuery>,
        at_least_head: bool,
        reader: &CallMetadata,
        label: &str,
    ) -> TestResult<riffdb_client_rust::NamedQueryResult> {
        let mut last_err = None;
        for _ in 0..40 {
            let mut query = make_query()?;
            if at_least_head {
                query = query.with_options(QueryOptions::new().at_least_admission_head())?;
            }
            match stable.execute_named_query(query, reader).await {
                Ok(res) => return Ok(res),
                Err(err) => {
                    last_err = Some(err);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        panic!("{label} never became ready: {last_err:?}");
    }

    let warm_vec = wait_ready(&mut stable, &vector_query, true, &reader, "VectorTopkJoin").await?;
    assert_eq!(warm_vec.fields["docs"].records.len(), 1);
    let warm_fts = wait_ready(&mut stable, &fts_query, false, &reader, "FtsSearch").await?;
    assert_eq!(warm_fts.fields["docs"].records.len(), 1);
    let warm_regex = wait_ready(&mut stable, &regex_query, false, &reader, "RegexLogs").await?;
    assert_eq!(warm_regex.fields["logs"].records.len(), 1);
    let warm_bill = wait_ready(
        &mut stable,
        &billing_query,
        false,
        &reader,
        "BillingSummary",
    )
    .await?;
    assert_eq!(
        warm_bill.fields["summary"].records[0]
            .fields
            .get("invoice_count"),
        Some(&ApplicationValue::U64(1))
    );

    // Phase 1: Continuously commit durable writes to unrelated org_b while
    // reading all 4 workloads against org_a. Every org_a read must succeed
    // with zero FreshnessUnsatisfied / StaleCursor errors.
    let stop_writer = Arc::new(AtomicBool::new(false));
    let writer_stop = Arc::clone(&stop_writer);
    let writer_endpoint = endpoint.clone();
    let writer_admin = admin.clone();
    let writer_org_b = org_b.clone();
    let writer_handle = tokio::spawn(async move {
        let mut writer = StableApplicationClient::connect(writer_endpoint)
            .await
            .expect("writer client connects");
        let mut seq = 1_u64;
        while !writer_stop.load(Ordering::Relaxed) && seq <= 40 {
            let cmd = ApplicationCommand::new(
                "SeedBillingInvoice",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String(format!("bg-b-inv-{seq}")),
                    ),
                    ("org_id".into(), writer_org_b.clone()),
                    (
                        "invoice_id".into(),
                        ApplicationValue::String(format!("inv-b-{seq}")),
                    ),
                    ("status".into(), ApplicationValue::String("paid".into())),
                    ("amount".into(), usd(2_500)),
                    ("issued_at".into(), ts(1_700_000_200 + seq as i64)),
                ]),
            )
            .expect("valid billing command");
            writer
                .execute_command(cmd, one_attempt(), &writer_admin)
                .await
                .expect("cross-tenant org_b write commits cleanly");
            seq += 1;
        }
        seq - 1
    });

    for round in 0..24 {
        let vec_res = stable
            .execute_named_query(vector_query()?, &reader)
            .await
            .unwrap_or_else(|err| panic!("VectorTopkJoin failed on round {round}: {err:?}"));
        assert_eq!(vec_res.fields["docs"].records.len(), 1);

        let fts_res = stable
            .execute_named_query(fts_query()?, &reader)
            .await
            .unwrap_or_else(|err| panic!("FtsSearch failed on round {round}: {err:?}"));
        assert_eq!(fts_res.fields["docs"].records.len(), 1);

        let regex_res = stable
            .execute_named_query(regex_query()?, &reader)
            .await
            .unwrap_or_else(|err| panic!("RegexLogs failed on round {round}: {err:?}"));
        assert_eq!(regex_res.fields["logs"].records.len(), 1);

        let bill_res = stable
            .execute_named_query(billing_query()?, &reader)
            .await
            .unwrap_or_else(|err| panic!("BillingSummary failed on round {round}: {err:?}"));
        assert_eq!(
            bill_res.fields["summary"].records[0]
                .fields
                .get("invoice_count"),
            Some(&ApplicationValue::U64(1))
        );
    }

    stop_writer.store(true, Ordering::Relaxed);
    let committed_bg_writes = writer_handle.await.expect("writer task joins");
    assert!(
        committed_bg_writes >= 1,
        "expected cross-tenant background writes to commit"
    );

    // Phase 2 (fail-closed same-tenant invalidation): mutate org_a itself and
    // assert immediate visibility across BillingSummary, FtsSearch, and RegexLogs.
    let inv_write = stable
        .execute_command(
            ApplicationCommand::new(
                "SeedBillingInvoice",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("inv-a-2".into()),
                    ),
                    ("org_id".into(), org_a.clone()),
                    (
                        "invoice_id".into(),
                        ApplicationValue::String("inv-a-2".into()),
                    ),
                    ("status".into(), ApplicationValue::String("paid".into())),
                    ("amount".into(), usd(15_000)),
                    ("issued_at".into(), ts(1_700_000_300)),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    let inv_head = inv_write.commit_sequence.expect("invoice commit sequence");
    let after_bill = stable
        .execute_named_query(
            billing_query()?.with_options(QueryOptions::new().read_after_commit(inv_head))?,
            &reader,
        )
        .await?;
    assert_eq!(
        after_bill.fields["summary"].records[0]
            .fields
            .get("invoice_count"),
        Some(&ApplicationValue::U64(2))
    );
    assert_eq!(
        after_bill.fields["summary"].records[0]
            .fields
            .get("gross_revenue"),
        Some(&ApplicationValue::Decimal {
            coefficient_twos_complement: 25_000_i16.to_be_bytes().to_vec(),
            scale: 2,
            precision: None,
        })
    );

    let doc_write = stable
        .execute_command(
            ApplicationCommand::new(
                "SeedSearchDoc",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("doc-a-2".into()),
                    ),
                    ("org_id".into(), org_a.clone()),
                    ("doc_id".into(), ApplicationValue::U64(10)),
                    (
                        "project_id".into(),
                        ApplicationValue::String("proj-1".into()),
                    ),
                    (
                        "body".into(),
                        ApplicationValue::String("second outage report for tenant alpha".into()),
                    ),
                    ("embedding".into(), vec3([0.9, 0.1, 0.0])),
                    (
                        "submitted_model".into(),
                        ApplicationValue::String("iso-3".into()),
                    ),
                    (
                        "submitted_version".into(),
                        ApplicationValue::String("v1".into()),
                    ),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    let _doc_head = doc_write.commit_sequence.expect("doc commit sequence");
    let after_fts = stable.execute_named_query(fts_query()?, &reader).await?;
    assert_eq!(after_fts.fields["docs"].records.len(), 2);

    let log_write = stable
        .execute_command(
            ApplicationCommand::new(
                "SeedServiceLog",
                Some(1),
                BTreeMap::from([
                    (
                        "idempotency_key".into(),
                        ApplicationValue::String("log-a-2".into()),
                    ),
                    ("org_id".into(), org_a.clone()),
                    ("log_id".into(), ApplicationValue::U64(10)),
                    (
                        "line".into(),
                        ApplicationValue::String("ERR-401 alpha second timeout".into()),
                    ),
                ]),
            )?,
            one_attempt(),
            &admin,
        )
        .await?;
    let _log_head = log_write.commit_sequence.expect("log commit sequence");
    let after_regex = stable.execute_named_query(regex_query()?, &reader).await?;
    assert_eq!(after_regex.fields["logs"].records.len(), 2);

    drop(client);
    drop(stable);
    process.shutdown_cleanly()?;
    Ok(())
}
