// req: QRY-001, PRJ-004
//! End-to-end proof that the first `long_pattern_v1` `contains` query against
//! each newly created partition succeeds on its first attempt over verified-TLS
//! gRPC and `riffdb-driverd`, after many partitions have accumulated
//! registered provider slots. A provider that is still warming must never
//! surface to the caller as `RDB-QUERY-0102` with `refresh_contract` guidance.

use std::collections::BTreeMap;
use std::fs;
use std::time::Instant;

use riffdb_client_rust::{
    ApplicationContract, ApplicationValue, AttemptBudget, NamedQuery, QueryOptions,
};
use riffdb_driver_host::{DriverResponse, DriverValue};

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, CommitProfile, PRIMARY_ROLE, ServerOptions, TestResult,
    TestWorkspace, app_uuid, execute_grpc_command, uuid_str,
};

/// Comfortably beyond the ~15 accumulated partitions at which the defect
/// reproduced, so every later first query observes a populated registry.
const PARTITIONS: u32 = 28;

const CONTRACT: &str = r#"
contract GuaranteeSuite version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<500>
    pattern_index by_title_pattern(
      title, profile unicode_fold_v1,
      operators (equals, starts_with, ends_with, contains, like, ilike, not_like, not_ilike),
      max_source_bytes 500, max_matched_bytes 9000, max_rows 500,
      max_total_matched_bytes 268435456, max_grams_per_row 500,
      max_distinct_grams 65535, max_postings 1048576, max_postings_bytes 67108864,
      max_pattern_bytes 500, max_pattern_atoms 500, max_candidates 500,
      max_verification_bytes 268435456, max_results 499, staleness_slo 60,
      replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000,
      retained_generations 8
    )
    text_index search((title weight 4), analyzer standard_v1, staleness_slo 60, replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000, result boolean_v1, max_terms 16, max_candidates 10000, max_results 1000)
  }

  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }

  command CreateDocument {
    input req_key: string<128>
    input org_id: uuid
    input doc_id: uuid
    input title: string<500>
    idempotency_key req_key
    create Document(org_id, doc_id) as stored else AlreadyExists {}
    set stored.title = title
    return Created {}
  }
}
"#;

const QUERY_PATTERN: &str = r#"
query PatternDocuments($org_id: Document.org_id, $needle: Document.title,
    $limit: Limit<100> = 25, $after: Cursor?) {
  candidates matching_documents: Document.doc_id
    from Document.doc_id using by_title_pattern
      where org_id == $org_id && title contains $needle
    within 500 else IntegrityFailure
  many documents from Document where org_id == $org_id && doc_id in matching_documents
    order by doc_id asc take $limit after $after else IntegrityFailure
  return Found { documents: documents { org_id doc_id title } }
  outcomes Found | IntegrityFailure
}
"#;

const QUERY_SEARCH: &str = r#"
query SearchDocuments($org_id: Document.org_id, $needle: Document.title,
    $limit: Limit<100> = 25, $cursor: Cursor?) {
  many documents from Document where org_id == $org_id
    matching(search, conjunction, $needle)
    order by doc_id asc take $limit after $cursor
  return Found { documents: documents { org_id doc_id title } }
  outcomes Found
}
"#;

fn write_application(ws: &TestWorkspace) -> TestResult<()> {
    fs::write(ws.app_dir.join("riffdb/contract.riff"), CONTRACT)?;
    fs::write(
        ws.app_dir.join("riffdb/queries/pattern_documents.riffq"),
        QUERY_PATTERN,
    )?;
    fs::write(
        ws.app_dir.join("riffdb/queries/search_documents.riffq"),
        QUERY_SEARCH,
    )?;
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "public-guarantees-long-pattern",
        "contract": {
            "source": "riffdb/contract.riff",
            "lineage": CONTRACT_LINEAGE,
            "version": CONTRACT_VERSION
        },
        "generation": {
            "go": "generated/go/client.go",
            "rust": "generated/rust/client.rs",
            "typescript": "generated/typescript/client.ts",
            "python": "generated/python/client.py",
            "mcp": "generated/mcp/tools.json"
        },
        "migrations": [],
        "query_modules": [
            {
                "name": "long_pattern_queries",
                "version": 1,
                "queries": [
                    { "name": "PatternDocuments", "source": "riffdb/queries/pattern_documents.riffq" },
                    { "name": "SearchDocuments", "source": "riffdb/queries/search_documents.riffq" }
                ]
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": PRIMARY_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["PatternDocuments", "SearchDocuments"],
                "commands": ["CreateDocument"],
                "event_streams": [],
                "watch_queries": [],
                "agent_subscriptions": [],
                "row_policies": []
            }
        ],
        "seed_inputs": []
    });
    fs::write(
        ws.app_dir.join("riffdb.application.json"),
        serde_json::to_vec_pretty(&manifest)?,
    )?;
    Ok(())
}

fn org(index: u32) -> u32 {
    1_000 + index
}

fn doc(index: u32) -> u32 {
    5_000 + index
}

fn single_attempt_query(
    app: &crate::support::DeployedApp,
    symbol: &str,
    org_index: u32,
    needle: &str,
    head: u64,
) -> TestResult<NamedQuery> {
    let public_name = app.driver_operation_name(symbol)?;
    let plan_hash = app
        .catalog
        .operation(&public_name)
        .and_then(|spec| spec.plan_hash())
        .ok_or_else(|| format!("missing plan hash for {public_name}"))?;
    Ok(NamedQuery::new(
        ApplicationContract::Exact {
            lineage: CONTRACT_LINEAGE.to_owned(),
            version: CONTRACT_VERSION,
            bundle_hash: Some(app.contract_bundle_hash),
        },
        symbol.to_owned(),
        Some(app.query_module_hash),
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org(org_index))),
            (
                "needle".to_owned(),
                ApplicationValue::String(needle.to_owned()),
            ),
        ]),
        None,
    )?
    .expect_plan_hash(plan_hash)
    .with_options(
        QueryOptions::new()
            .read_after_commit(head)
            .with_maximum_attempts(AttemptBudget::new(1).ok_or("attempt budget")?),
    )?)
}

fn assert_one_document(
    label: &str,
    org_index: u32,
    documents: &[BTreeMap<String, ApplicationValue>],
) -> TestResult<()> {
    if documents.len() != 1 {
        return Err(format!(
            "{label} partition {org_index}: expected exactly one document, got {}",
            documents.len()
        )
        .into());
    }
    if documents[0].get("doc_id") != Some(&app_uuid(doc(org_index))) {
        return Err(format!("{label} partition {org_index}: wrong document {documents:?}").into());
    }
    Ok(())
}

struct Session<'a> {
    client: riffdb_client_rust::StableApplicationClient,
    metadata: riffdb_client_rust::CallMetadata,
    app: &'a crate::support::DeployedApp,
}

async fn create_document(
    session: &mut Session<'_>,
    org_index: u32,
    doc_id: u32,
    title: String,
) -> TestResult<u64> {
    let command = session.app.build_grpc_command(
        "CreateDocument",
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String(format!("lp-create-{org_index}-{doc_id}")),
            ),
            ("org_id".to_owned(), app_uuid(org(org_index))),
            ("doc_id".to_owned(), app_uuid(doc_id)),
            ("title".to_owned(), ApplicationValue::String(title)),
        ]),
    )?;
    let created = execute_grpc_command(&mut session.client, &session.metadata, command, 3).await?;
    Ok(created.commit_sequence.ok_or("missing commit sequence")?)
}

/// One single-attempt gRPC query that must succeed with exactly the
/// partition's seeded document.
async fn query_first_attempt(
    session: &mut Session<'_>,
    symbol: &str,
    needle: &str,
    org_index: u32,
    head: u64,
    label: &str,
) -> TestResult<()> {
    let started = Instant::now();
    let query = single_attempt_query(session.app, symbol, org_index, needle, head)?;
    let result = session
        .client
        .execute_named_query(query, &session.metadata)
        .await
        .map_err(|error| {
            let semantic = error.semantic_error().map(|error| {
                (
                    error.code().as_str(),
                    error.code().recovery_action(),
                    error.code().fixes(),
                )
            });
            format!(
                "{label}: {symbol} on partition {org_index} failed on its first attempt after \
                 {:?}: {semantic:?}",
                started.elapsed()
            )
        })?;
    let documents = result.fields["documents"]
        .records
        .iter()
        .map(|record| record.fields.clone())
        .collect::<Vec<_>>();
    assert_one_document(&format!("{label} {symbol}"), org_index, &documents)
}

pub(crate) async fn run() -> TestResult<()> {
    let ws = TestWorkspace::new("pg-long-pattern")?;
    let _server = ws.spawn_server(&ServerOptions {
        commit_profile: CommitProfile::StandardGroup,
        environment: "development",
        authorization_diagnostics: None,
    })?;
    ws.bootstrap_operator()?;
    write_application(&ws)?;
    let app = ws.lock_and_deploy_written(PRIMARY_ROLE)?;
    let (client, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    let mut session = Session {
        client,
        metadata,
        app: &app,
    };
    let driver = ws
        .spawn_driver_host(&app.role_credential_path, PRIMARY_ROLE, "driver-lp.sock")
        .await?;
    let mut socket = driver.connect(PRIMARY_ROLE).await?;

    // 1. Accumulate warm long-pattern and text_index slots, one partition at a
    //    time; each partition's first query must succeed on attempt 0.
    for index in 0..PARTITIONS {
        let head = create_document(
            &mut session,
            index,
            doc(index),
            format!("Quarterly Alpha Report {index}"),
        )
        .await?;
        for (symbol, needle) in [
            ("PatternDocuments", "alpha rep"),
            ("SearchDocuments", "alpha"),
        ] {
            query_first_attempt(&mut session, symbol, needle, index, head, "accumulate").await?;
        }
    }

    // 2. Ongoing writes land in every warm partition, so the background worker
    //    has a full rebuild queued for each of them. A brand-new partition's
    //    first query (either provider family) must not wait behind that sweep,
    //    and a warm partition read after its own write must not either. Before
    //    the fix this returned RDB-QUERY-0102 (refresh_contract,
    //    pin_active_module) after the 250 ms readiness window.
    let mut serial = 100_000_u32;
    for round in 0..4_u32 {
        let mut warm_head = 0;
        for index in 0..PARTITIONS {
            serial += 1;
            warm_head =
                create_document(&mut session, index, serial, format!("Beta memo {serial}")).await?;
        }
        let fresh = 200 + round;
        let head = create_document(
            &mut session,
            fresh,
            doc(fresh),
            format!("Quarterly Alpha Report {fresh}"),
        )
        .await?;
        let symbols = if round % 2 == 0 {
            [
                ("PatternDocuments", "alpha rep"),
                ("SearchDocuments", "alpha"),
            ]
        } else {
            [
                ("SearchDocuments", "alpha"),
                ("PatternDocuments", "alpha rep"),
            ]
        };
        for (symbol, needle) in symbols {
            query_first_attempt(
                &mut session,
                symbol,
                needle,
                fresh,
                head,
                "cold after writes",
            )
            .await?;
        }
        query_first_attempt(
            &mut session,
            "PatternDocuments",
            "alpha rep",
            PARTITIONS - 1,
            warm_head.max(head),
            "warm read-after-write",
        )
        .await?;
    }

    // 3. riffdb-driverd: a fresh partition per query, one attempt each.
    for index in PARTITIONS..PARTITIONS + 6 {
        let head = create_document(
            &mut session,
            index,
            doc(index),
            format!("Quarterly Alpha Report {index}"),
        )
        .await?;
        // `driver_query_request` submits exactly one attempt.
        let request = app.driver_query_request(
            "PatternDocuments",
            BTreeMap::from([
                ("org_id".to_owned(), DriverValue::Uuid(uuid_str(org(index)))),
                (
                    "needle".to_owned(),
                    DriverValue::String("alpha rep".to_owned()),
                ),
            ]),
            None,
            Some(head),
        )?;
        let response = socket
            .invoke(
                CONTRACT_LINEAGE,
                CONTRACT_VERSION,
                Some(&app.contract_bundle_hex),
                request,
                false,
            )
            .await
            .map(|(response, _)| response)
            .map_err(|error| {
                format!(
                    "driverd first long-pattern query on new partition {index}: {:?} {:?}",
                    error.kind, error.details
                )
            })?;
        let DriverResponse::Result {
            value: DriverValue::Record(top),
            ..
        } = response
        else {
            return Err(format!("driverd partition {index}: unexpected response shape").into());
        };
        if top.get("outcome") != Some(&DriverValue::Enum("Found".to_owned())) {
            return Err(format!("driverd partition {index}: {top:?}").into());
        }
    }
    Ok(())
}
