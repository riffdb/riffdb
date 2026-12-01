// req: QRY-001, PRJ-004, DRV-005, DRV-019
//! A derived provider that is still building when a query's bounded readiness
//! window ends is a freshness refusal, not an unavailable query (ADR-0164
//! decision 4). Over verified-TLS gRPC, `riffdb-driverd`, and the Go,
//! TypeScript and Python SDKs on that driver:
//!
//! - an exact `contains` text-key query whose first partition build outlasts the
//!   window returns `RDB-PROJECTION-0103` with `retry` / `retry_later`
//!   guidance, never `RDB-QUERY-0102` with `refresh_contract` /
//!   `pin_active_module`, when the caller allows one attempt;
//! - the same query with `maximum_attempts = 3` succeeds once the build
//!   finishes, because the client retries the freshness refusal with backoff;
//! - the first demand of a cold columnar (vector) source answers with the
//!   same freshness refusal.
//!
//! The fixture daemon holds each exact slot's first build for
//! [`EXACT_BUILD_HOLD_MS`], a fixed delay longer than the 250 ms server
//! readiness window and shorter than the three-attempt retry span. The hold
//! starts only after the waiting request registers its demand, so the first
//! attempt can never observe a published slot.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use riffdb_client_rust::{
    ApplicationClientError, ApplicationContract, ApplicationValue, AttemptBudget, NamedQuery,
    NamedQueryResult, QueryOptions,
};
use riffdb_driver_host::{DriverRequest, DriverResponse, DriverValue};
use riffdb_errors::{ApplicationErrorCode, ApplicationFixCode, ApplicationRecoveryAction};
use riffdb_types::CanonicalVector;
use serde_json::Value;

use crate::support::{
    CONTRACT_LINEAGE, CONTRACT_VERSION, CommitProfile, DeployedApp, PRIMARY_ROLE, ServerOptions,
    TestResult, TestWorkspace, app_uuid, execute_grpc_command, uuid_str,
};

/// Fixture hold applied to each exact slot's first build.
pub(crate) const EXACT_BUILD_HOLD_MS: u64 = 350;

const FRESHNESS_CODE: &str = "RDB-PROJECTION-0103";

const CONTRACT: &str = r#"
contract GuaranteeSuite version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    field body: string<1024>
    index by_title (org_id, title, doc_id) text_key(title, binary_utf8_v1)
    vector_field embedding(4, cosine, (title, body), staleness_slo 60,
      model "embed-v1", current_version "2026-08-21",
      replay_age_seconds 86400, replay_bytes 1073741824,
      replay_backlog 100000)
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
    input title: string<256>
    input body: string<1024>
    input embedding: vector<4>
    input submitted_model: string<256>
    input submitted_version: string<256>
    idempotency_key req_key
    create Document(org_id, doc_id) as stored else AlreadyExists {}
    set stored.title = title
    set stored.body = body
    embed stored.embedding = embedding
      from (submitted_model, submitted_version)
    return Created {}
  }
}
"#;

const QUERY_SEARCH: &str = r#"
query SearchDocuments($org_id: Document.org_id, $needle: Document.title,
    $limit: Limit<499> = 50, $offset: u64 = 0) {
  many documents from Document
    where org_id == $org_id && title contains $needle
    order by title asc, doc_id asc
    take $limit offset $offset
  aggregate total from documents { exact_count() as value }
  return Found {
    documents: documents { org_id doc_id title }
    total: total { value }
  }
  outcomes Found
}
"#;

const QUERY_SIMILAR: &str = r#"
query SimilarDocuments($org_id: Document.org_id, $query_vector: Document.embedding,
    $k: Limit<100>) {
  source projected Document.embedding
  freshness available

  many documents from Document
    where org_id == $org_id
    nearest(embedding, $query_vector, $k)

  return Found { documents: documents { org_id doc_id title } }
  outcomes Found
}
"#;

fn write_application(ws: &TestWorkspace) -> TestResult<()> {
    fs::write(ws.app_dir.join("riffdb/contract.riff"), CONTRACT)?;
    fs::write(
        ws.app_dir.join("riffdb/queries/search_documents.riffq"),
        QUERY_SEARCH,
    )?;
    fs::write(
        ws.app_dir.join("riffdb/queries/similar_documents.riffq"),
        QUERY_SIMILAR,
    )?;
    let manifest = serde_json::json!({
        "schema": "riffdb.application-source/v6",
        "application": "public-guarantees-warming",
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
                "name": "warming_queries",
                "version": 1,
                "queries": [
                    { "name": "SearchDocuments", "source": "riffdb/queries/search_documents.riffq" },
                    { "name": "SimilarDocuments", "source": "riffdb/queries/similar_documents.riffq" }
                ]
            }
        ],
        "reactive_modules": [],
        "roles": [
            {
                "name": PRIMARY_ROLE,
                "environment": "development",
                "tenant_scope": "global",
                "queries": ["SearchDocuments", "SimilarDocuments"],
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
    3_000 + index
}

fn doc(index: u32) -> u32 {
    7_000 + index
}

struct Session<'a> {
    client: riffdb_client_rust::StableApplicationClient,
    metadata: riffdb_client_rust::CallMetadata,
    app: &'a DeployedApp,
}

/// Writes one document into the fresh partition `org(index)` and returns its
/// commit sequence.
async fn create_document(session: &mut Session<'_>, index: u32) -> TestResult<u64> {
    let command = session.app.build_grpc_command(
        "CreateDocument",
        BTreeMap::from([
            (
                "req_key".to_owned(),
                ApplicationValue::String(format!("warming-create-{index}")),
            ),
            ("org_id".to_owned(), app_uuid(org(index))),
            ("doc_id".to_owned(), app_uuid(doc(index))),
            (
                "title".to_owned(),
                ApplicationValue::String(format!("Alpha report {index}")),
            ),
            (
                "body".to_owned(),
                ApplicationValue::String("quarterly figures".to_owned()),
            ),
            (
                "embedding".to_owned(),
                ApplicationValue::Vector(CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.5])?),
            ),
            (
                "submitted_model".to_owned(),
                ApplicationValue::String("embed-v1".to_owned()),
            ),
            (
                "submitted_version".to_owned(),
                ApplicationValue::String("2026-08-21".to_owned()),
            ),
        ]),
    )?;
    let created = execute_grpc_command(&mut session.client, &session.metadata, command, 3).await?;
    Ok(created.commit_sequence.ok_or("missing commit sequence")?)
}

fn named_query(
    app: &DeployedApp,
    symbol: &str,
    parameters: BTreeMap<String, ApplicationValue>,
    options: QueryOptions,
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
        parameters,
        None,
    )?
    .expect_plan_hash(plan_hash)
    .with_options(options)?)
}

async fn search(
    session: &mut Session<'_>,
    index: u32,
    head: u64,
    attempts: u32,
) -> TestResult<Result<NamedQueryResult, ApplicationClientError>> {
    let query = named_query(
        session.app,
        "SearchDocuments",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org(index))),
            (
                "needle".to_owned(),
                ApplicationValue::String("Alpha".to_owned()),
            ),
        ]),
        QueryOptions::new()
            .read_after_commit(head)
            .with_maximum_attempts(AttemptBudget::new(attempts).ok_or("attempt budget")?),
    )?;
    Ok(session
        .client
        .execute_named_query(query, &session.metadata)
        .await)
}

async fn similar(
    session: &mut Session<'_>,
    index: u32,
    attempts: u32,
) -> TestResult<Result<NamedQueryResult, ApplicationClientError>> {
    let query = named_query(
        session.app,
        "SimilarDocuments",
        BTreeMap::from([
            ("org_id".to_owned(), app_uuid(org(index))),
            (
                "query_vector".to_owned(),
                ApplicationValue::Vector(CanonicalVector::new(vec![1.0, 0.0, 0.0, 0.5])?),
            ),
            ("k".to_owned(), ApplicationValue::U64(5)),
        ]),
        QueryOptions::new()
            .with_maximum_attempts(AttemptBudget::new(attempts).ok_or("attempt budget")?),
    )?;
    Ok(session
        .client
        .execute_named_query(query, &session.metadata)
        .await)
}

fn document_count(result: &NamedQueryResult) -> usize {
    result
        .fields
        .get("documents")
        .map_or(0, |documents| documents.records.len())
}

/// The refused call carries the freshness family and its retry guidance.
fn assert_freshness_refusal(
    label: &str,
    result: Result<NamedQueryResult, ApplicationClientError>,
) -> TestResult<()> {
    let error = match result {
        Ok(result) => {
            return Err(format!(
                "{label}: expected {FRESHNESS_CODE}, but the query succeeded with {} documents",
                document_count(&result)
            )
            .into());
        }
        Err(error) => error,
    };
    let semantic = error
        .semantic_error()
        .map(|error| (error.code(), error.recovery_action(), error.fixes()));
    if semantic
        != Some((
            ApplicationErrorCode::FreshnessUnsatisfied,
            ApplicationRecoveryAction::Retry,
            &[ApplicationFixCode::RetryLater][..],
        ))
    {
        return Err(format!(
            "{label}: expected {FRESHNESS_CODE} with retry / retry_later, got {semantic:?} ({error})"
        )
        .into());
    }
    Ok(())
}

fn assert_one_document(
    label: &str,
    result: Result<NamedQueryResult, ApplicationClientError>,
) -> TestResult<()> {
    match result {
        Ok(result) if document_count(&result) == 1 => Ok(()),
        Ok(result) => Err(format!(
            "{label}: expected one document, got {}",
            document_count(&result)
        )
        .into()),
        Err(error) => {
            let semantic = error.semantic_error().map(|error| {
                (
                    error.code().as_str(),
                    error.code().recovery_action(),
                    error.code().fixes(),
                )
            });
            Err(format!("{label}: query failed: {semantic:?} ({error})").into())
        }
    }
}

/// Waits, through bounded single-attempt queries, until the partition's held
/// build has published, so the next step starts with an idle provider worker.
/// Each attempt waits at most the server readiness window; a still-building
/// slot is not a failure here, whatever code it carries.
async fn settle(session: &mut Session<'_>, index: u32, head: u64) -> TestResult<()> {
    for _ in 0..40 {
        match search(session, index, head, 1).await? {
            Ok(result) if document_count(&result) == 1 => return Ok(()),
            Ok(result) => {
                return Err(format!(
                    "settle partition {index}: expected one document, got {}",
                    document_count(&result)
                )
                .into());
            }
            Err(error)
                if matches!(
                    error.semantic_error().map(|error| error.code()),
                    Some(
                        ApplicationErrorCode::FreshnessUnsatisfied
                            | ApplicationErrorCode::QueryUnavailable
                    )
                ) => {}
            Err(error) => return Err(format!("settle partition {index}: {error}").into()),
        }
    }
    Err(format!("settle partition {index}: the provider never published").into())
}

fn driver_request(
    app: &DeployedApp,
    index: u32,
    head: u64,
    attempts: u32,
) -> TestResult<DriverRequest> {
    let mut request = app.driver_query_request(
        "SearchDocuments",
        BTreeMap::from([
            ("org_id".to_owned(), DriverValue::Uuid(uuid_str(org(index)))),
            ("needle".to_owned(), DriverValue::String("Alpha".to_owned())),
        ]),
        None,
        Some(head),
    )?;
    let DriverRequest::Invoke { options, .. } = &mut request else {
        return Err("driver query request is not an invocation".into());
    };
    options.maximum_attempts = attempts;
    Ok(request)
}

fn record(failures: &mut Vec<String>, outcome: TestResult<()>) {
    if let Err(error) = outcome {
        failures.push(error.to_string());
    }
}

fn check_driver_outcome(
    attempts: u32,
    outcome: Result<DriverResponse, riffdb_driver_host::BindingError>,
) -> TestResult<()> {
    match (attempts, outcome) {
        (1, Err(error)) => {
            let details = error.details.unwrap_or(Value::Null);
            if error.kind == "application"
                && details["code"] == FRESHNESS_CODE
                && details["recovery_action"] == "retry"
                && details["fixes"] == serde_json::json!(["retry_later"])
            {
                return Ok(());
            }
            Err(format!(
                "driverd maximum_attempts=1: expected {FRESHNESS_CODE} with retry / retry_later, \
                 got {} {details}",
                error.kind
            )
            .into())
        }
        (
            3,
            Ok(DriverResponse::Result {
                value: DriverValue::Record(top),
                ..
            }),
        ) => match top.get("documents") {
            Some(DriverValue::List(documents)) if documents.len() == 1 => Ok(()),
            _ => Err(format!("driverd maximum_attempts=3: {top:?}").into()),
        },
        (_, Ok(response)) => Err(format!(
            "driverd maximum_attempts={attempts}: unexpected response {response:?}"
        )
        .into()),
        (_, Err(error)) => Err(format!(
            "driverd maximum_attempts={attempts}: {} {}",
            error.kind,
            error.details.unwrap_or(Value::Null)
        )
        .into()),
    }
}

fn check_sdk_report(language: Language, report: &Value) -> TestResult<()> {
    let label = language.label();
    let mut problems = Vec::new();
    if report["three"]["ok"] != true || report["three"]["documents"] != 1 {
        problems.push(format!(
            "maximum_attempts=3 did not succeed after the build: {}",
            report["three"]
        ));
    }
    if report["one"]["ok"] != false
        || report["one"]["code"] != FRESHNESS_CODE
        || report["one"]["recovery"] != "retry"
    {
        problems.push(format!(
            "maximum_attempts=1 did not return {FRESHNESS_CODE} with retry: {}",
            report["one"]
        ));
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(format!("{label} SDK: {}", problems.join("; ")).into())
    }
}

pub(crate) async fn run() -> TestResult<()> {
    let ws = TestWorkspace::new("pg-warming")?;
    let _server = ws.spawn_server_with_env(
        &ServerOptions {
            commit_profile: CommitProfile::StandardGroup,
            environment: "development",
            authorization_diagnostics: None,
        },
        &[(
            crate::support::EXACT_BUILD_HOLD_ENV,
            EXACT_BUILD_HOLD_MS.to_string(),
        )],
    )?;
    ws.bootstrap_operator()?;
    write_application(&ws)?;
    let app = ws.lock_and_deploy_written(PRIMARY_ROLE)?;
    let (client, metadata) = ws.connect_app_client(&app.role_credential_path).await?;
    let mut session = Session {
        client,
        metadata,
        app: &app,
    };
    let mut failures = Vec::new();

    // 1. gRPC, one attempt: the held build outlasts the readiness window.
    let head = create_document(&mut session, 1).await?;
    let started = Instant::now();
    let refused = search(&mut session, 1, head, 1).await?;
    record(
        &mut failures,
        assert_freshness_refusal(
            &format!(
                "gRPC maximum_attempts=1 on a building exact text partition ({:?})",
                started.elapsed()
            ),
            refused,
        ),
    );
    settle(&mut session, 1, head).await?;

    // 2. gRPC, three attempts: the client retries the freshness refusal and
    //    the query succeeds once the build publishes.
    let head = create_document(&mut session, 2).await?;
    let started = Instant::now();
    let retried = search(&mut session, 2, head, 3).await?;
    record(
        &mut failures,
        assert_one_document(
            &format!(
                "gRPC maximum_attempts=3 on a building exact text partition ({:?})",
                started.elapsed()
            ),
            retried,
        ),
    );
    settle(&mut session, 2, head).await?;

    // 3. The first demand of the cold columnar vector source answers with the
    //    freshness refusal, then serves once activation publishes.
    record(
        &mut failures,
        assert_freshness_refusal(
            "gRPC first demand of a cold columnar vector source",
            similar(&mut session, 1, 1).await?,
        ),
    );
    // Ten attempts per call: the client's retry backoff paces the polling.
    let mut served = false;
    let mut last = String::new();
    for _ in 0..20 {
        match similar(&mut session, 1, 10).await? {
            Ok(result) if document_count(&result) == 1 => {
                served = true;
                break;
            }
            Ok(result) => {
                return Err(format!(
                    "columnar vector source served {} documents",
                    document_count(&result)
                )
                .into());
            }
            Err(error)
                if matches!(
                    error.semantic_error().map(|error| error.code()),
                    Some(
                        ApplicationErrorCode::FreshnessUnsatisfied
                            | ApplicationErrorCode::QueryUnavailable
                    )
                ) =>
            {
                last = error.to_string();
            }
            Err(error) => return Err(format!("columnar vector source: {error}").into()),
        }
    }
    if !served {
        return Err(format!("columnar vector source never served after activation: {last}").into());
    }

    // 4. riffdb-driverd: the same query through the driver host.
    let driver = ws
        .spawn_driver_host(&app.role_credential_path, PRIMARY_ROLE, "driver-warm.sock")
        .await?;
    let mut socket = driver.connect(PRIMARY_ROLE).await?;
    for (index, attempts) in [(3_u32, 1_u32), (4, 3)] {
        let head = create_document(&mut session, index).await?;
        let request = driver_request(&app, index, head, attempts)?;
        let outcome = socket
            .invoke(
                CONTRACT_LINEAGE,
                CONTRACT_VERSION,
                Some(&app.contract_bundle_hex),
                request,
                false,
            )
            .await
            .map(|(response, _)| response);
        record(&mut failures, check_driver_outcome(attempts, outcome));
        settle(&mut session, index, head).await?;
    }

    // 5. Go, TypeScript and Python generated clients on riffdb-driverd. Each
    //    cell runs maximum_attempts=3 on one fresh partition, then
    //    maximum_attempts=1 on another.
    let cells = SdkCells::prepare(&ws)?;
    for (offset, language) in [
        (10_u32, Language::Go),
        (20, Language::TypeScript),
        (30, Language::Python),
    ] {
        let three = offset + 1;
        let one = offset + 2;
        let head_three = create_document(&mut session, three).await?;
        let head_one = create_document(&mut session, one).await?;
        let report = cells
            .run(
                language,
                &driver.socket_path,
                &[
                    ("PG_ORG_THREE", uuid_str(org(three))),
                    ("PG_HEAD_THREE", head_three.to_string()),
                    ("PG_ORG_ONE", uuid_str(org(one))),
                    ("PG_HEAD_ONE", head_one.to_string()),
                ],
            )
            .await?;
        record(&mut failures, check_sdk_report(language, &report));
        settle(&mut session, three, head_three).await?;
        settle(&mut session, one, head_one).await?;
    }

    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{} warming-provider checks failed:\n  {}",
            failures.len(),
            failures.join("\n  ")
        )
        .into())
    }
}

#[derive(Clone, Copy)]
enum Language {
    Go,
    TypeScript,
    Python,
}

impl Language {
    const fn label(self) -> &'static str {
        match self {
            Self::Go => "Go",
            Self::TypeScript => "TypeScript",
            Self::Python => "Python",
        }
    }
}

/// Prepared generated-client programs for each SDK.
struct SdkCells {
    go_binary: PathBuf,
    ts_script: PathBuf,
    ts_runtime: PathBuf,
    ts_generated: PathBuf,
    py_script: PathBuf,
    python_path: std::ffi::OsString,
}

impl SdkCells {
    fn prepare(ws: &TestWorkspace) -> TestResult<Self> {
        let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let cells_root = ws.root().join("sdk-cells");
        fs::create_dir_all(&cells_root)?;

        // Go: a module that replaces the runtime with the in-tree source.
        let go_root = cells_root.join("go");
        fs::create_dir_all(go_root.join("generated"))?;
        fs::copy(
            ws.app_dir.join("generated/go/client.go"),
            go_root.join("generated/client.go"),
        )?;
        fs::write(
            go_root.join("go.mod"),
            format!(
                "module riffdb.dev/pg-warming\n\ngo 1.24\n\nrequire riffdb.dev/application v0.0.0\n\nreplace riffdb.dev/application => {}\n",
                repo_root.join("clients/go/runtime").display()
            ),
        )?;
        fs::create_dir_all(go_root.join("cmd/cell"))?;
        fs::write(go_root.join("cmd/cell/main.go"), GO_CELL)?;
        let go_binary = go_root.join("pg-warming-cell");
        let go_cache =
            std::env::var_os("GOCACHE").map_or_else(|| cells_root.join("go-cache"), PathBuf::from);
        let go_path =
            std::env::var_os("GOPATH").map_or_else(|| cells_root.join("go-path"), PathBuf::from);
        let built = Command::new("go")
            .current_dir(&go_root)
            .env("GOCACHE", &go_cache)
            .env("GOPATH", &go_path)
            .env("GOPROXY", "off")
            .env("GOFLAGS", "-buildvcs=false")
            .args(["build", "-o"])
            .arg(&go_binary)
            .arg("./cmd/cell")
            .output()
            .map_err(|error| format!("failed to invoke `go build`: {error}"))?;
        if !built.status.success() {
            return Err(format!(
                "go build of the warming cell failed: {}",
                String::from_utf8_lossy(&built.stderr)
            )
            .into());
        }

        // TypeScript: compile the generated client against the built runtime.
        let ts_runtime = repo_root.join("clients/typescript/runtime/dist/index.js");
        if !ts_runtime.is_file() {
            return Err(format!("missing TypeScript runtime {}", ts_runtime.display()).into());
        }
        let tsc = repo_root.join("clients/typescript/runtime/node_modules/.bin/tsc");
        let ts_dist = cells_root.join("ts-dist");
        fs::create_dir_all(&ts_dist)?;
        let compiled = Command::new(&tsc)
            .arg(ws.app_dir.join("generated/typescript/client.ts"))
            .args([
                "--target",
                "ES2022",
                "--module",
                "NodeNext",
                "--moduleResolution",
                "NodeNext",
                "--strict",
                "--skipLibCheck",
                "--outDir",
            ])
            .arg(&ts_dist)
            .output()
            .map_err(|error| format!("failed to invoke tsc ({}): {error}", tsc.display()))?;
        if !compiled.status.success() {
            return Err(format!(
                "tsc of the generated client failed: {}{}",
                String::from_utf8_lossy(&compiled.stdout),
                String::from_utf8_lossy(&compiled.stderr)
            )
            .into());
        }
        let ts_script = cells_root.join("cell.mjs");
        fs::write(&ts_script, TS_CELL)?;

        // Python: the in-tree runtime package plus the native driver binding.
        let py_root = cells_root.join("py");
        let py_package = py_root.join("riffdb_application");
        fs::create_dir_all(&py_package)?;
        let runtime_source = repo_root.join("clients/python/runtime/src/riffdb_application");
        for name in ["__init__.py", "_binding.py", "operator.py"] {
            fs::copy(runtime_source.join(name), py_package.join(name))?;
        }
        fs::copy(python_native_library()?, py_package.join("_native.so"))?;
        let py_script = cells_root.join("cell.py");
        fs::write(&py_script, PY_CELL)?;
        let python_path = std::env::join_paths([py_root, ws.app_dir.join("generated/python")])?;

        Ok(Self {
            go_binary,
            ts_script,
            ts_runtime,
            ts_generated: ts_dist.join("client.js"),
            py_script,
            python_path,
        })
    }

    async fn run(
        &self,
        language: Language,
        socket: &Path,
        variables: &[(&str, String)],
    ) -> TestResult<Value> {
        let mut command = match language {
            Language::Go => Command::new(&self.go_binary),
            Language::TypeScript => {
                let mut command = Command::new("node");
                command
                    .arg(&self.ts_script)
                    .env("PG_TS_RUNTIME", &self.ts_runtime)
                    .env("PG_TS_GENERATED", &self.ts_generated);
                command
            }
            Language::Python => {
                let python = std::env::var("PYTHON").unwrap_or_else(|_| "python3".to_owned());
                let mut command = Command::new(python);
                command
                    .arg(&self.py_script)
                    .env("PYTHONDONTWRITEBYTECODE", "1")
                    .env("PYTHONPATH", &self.python_path);
                command
            }
        };
        command
            .env("PG_DRIVER_SOCKET", socket)
            .env("PG_ROLE", PRIMARY_ROLE);
        for (name, value) in variables {
            command.env(name, value);
        }
        let label = language.label();
        // The driver host serves on this runtime; never block its workers.
        let output = tokio::task::spawn_blocking(move || command.output())
            .await?
            .map_err(|error| format!("failed to start the {label} cell: {error}"))?;
        let stdout = String::from_utf8_lossy(&output.stdout);
        let report = stdout
            .lines()
            .rev()
            .find_map(|line| line.strip_prefix("pg-warming-report\t"))
            .ok_or_else(|| {
                format!(
                    "{label} cell produced no report ({}): {stdout}{}",
                    output.status,
                    String::from_utf8_lossy(&output.stderr)
                )
            })?;
        Ok(serde_json::from_str(report)?)
    }
}

fn python_native_library() -> TestResult<PathBuf> {
    if let Some(path) = std::env::var_os("RIFFDB_PG_PYTHON_NATIVE") {
        return Ok(PathBuf::from(path));
    }
    // `target/<profile>/deps/public_guarantees-*` sits beside the cdylib.
    let exe = std::env::current_exe()?;
    let profile = exe
        .parent()
        .and_then(Path::parent)
        .ok_or("test binary has no profile directory")?;
    for name in ["lib_native.so", "lib_native.dylib"] {
        let candidate = profile.join(name);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    Err(format!(
        "riffdb-client-python-native is not built in {}; run `cargo build -p riffdb-client-python-native` \
         or set RIFFDB_PG_PYTHON_NATIVE",
        profile.display()
    )
    .into())
}

const GO_CELL: &str = r#"package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	riffdb "riffdb.dev/application"
	generated "riffdb.dev/pg-warming/generated"
)

type outcome struct {
	Ok        bool   `json:"ok"`
	Documents int    `json:"documents"`
	Code      string `json:"code,omitempty"`
	Recovery  string `json:"recovery,omitempty"`
	Error     string `json:"error,omitempty"`
}

func search(client *generated.Client, org string, head string, attempts uint32) outcome {
	commit, err := strconv.ParseUint(head, 10, 64)
	if err != nil {
		return outcome{Error: err.Error()}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	result, err := client.SearchDocuments(ctx, generated.SearchDocumentsParams{OrgId: org, Needle: "Alpha"}, generated.QueryOptions{MaximumAttempts: attempts, ReadAfterCommit: &commit})
	if err != nil {
		var application *riffdb.ApplicationError
		if errors.As(err, &application) {
			return outcome{Code: application.Details.Code, Recovery: application.Details.RecoveryAction}
		}
		return outcome{Error: err.Error()}
	}
	found, ok := generated.IsSearchDocumentsFound(result.Value)
	if !ok {
		return outcome{Error: "unexpected SearchDocuments outcome"}
	}
	return outcome{Ok: true, Documents: len(found.Documents)}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	client, err := generated.Connect(ctx, os.Getenv("PG_DRIVER_SOCKET"), os.Getenv("PG_ROLE"), "default")
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(1)
	}
	defer client.Close()
	report := map[string]outcome{
		"three": search(client, os.Getenv("PG_ORG_THREE"), os.Getenv("PG_HEAD_THREE"), 3),
	}
	report["one"] = search(client, os.Getenv("PG_ORG_ONE"), os.Getenv("PG_HEAD_ONE"), 1)
	encoded, _ := json.Marshal(report)
	fmt.Printf("pg-warming-report\t%s\n", encoded)
}
"#;

const TS_CELL: &str = r#"import { pathToFileURL } from "node:url";

const runtime = await import(pathToFileURL(process.env.PG_TS_RUNTIME).href);
const generated = await import(pathToFileURL(process.env.PG_TS_GENERATED).href);
const { DriverApplicationTransport, DriverGeneratedApplicationTransport } = runtime;
const { GuaranteeSuiteClient, driverIdentity } = generated;

async function search(client, org, head, attempts) {
  try {
    const result = await client.searchDocuments(
      { org_id: org, needle: "Alpha", limit: 50, offset: 0n },
      { readAfterCommit: BigInt(head), maximumAttempts: attempts },
    );
    if (result.value.outcome !== "Found") return { ok: false, error: `outcome ${result.value.outcome}` };
    return { ok: true, documents: result.value.documents.length };
  } catch (error) {
    if (error?.details?.code !== undefined) {
      return { ok: false, code: error.details.code, recovery: error.details.recoveryAction };
    }
    return { ok: false, error: String(error) };
  }
}

const driver = await DriverApplicationTransport.connect({
  socketPath: process.env.PG_DRIVER_SOCKET,
  identity: driverIdentity(process.env.PG_ROLE, "default"),
});
try {
  const client = new GuaranteeSuiteClient(new DriverGeneratedApplicationTransport(driver), 3);
  const report = {};
  report.three = await search(client, process.env.PG_ORG_THREE, process.env.PG_HEAD_THREE, 3);
  report.one = await search(client, process.env.PG_ORG_ONE, process.env.PG_HEAD_ONE, 1);
  console.log(`pg-warming-report\t${JSON.stringify(report)}`);
} finally {
  await driver.shutdown();
}
"#;

const PY_CELL: &str = r#"from __future__ import annotations

import json
import os
from uuid import UUID

from client import GuaranteeSuiteClient, SearchDocumentsFound, SearchDocumentsParams
from riffdb_application import (
    AttemptBudget,
    CallMetadata,
    DatabaseAlias,
    QueryOptions,
    RiffDbApplicationError,
    SyncApplicationTransport,
)


def search(client: GuaranteeSuiteClient, org: str, head: str, attempts: int) -> dict[str, object]:
    try:
        result = client.search_documents(
            SearchDocumentsParams(org_id=UUID(org), needle="Alpha"),
            QueryOptions(read_after_commit=int(head), maximum_attempts=attempts),
        )
    except RiffDbApplicationError as error:
        return {
            "ok": False,
            "code": error.details.code.value,
            "recovery": error.details.recovery_action,
        }
    except Exception as error:  # noqa: BLE001 - reported to the harness
        return {"ok": False, "error": f"{type(error).__name__}: {error}"}
    if not isinstance(result.value, SearchDocumentsFound):
        return {"ok": False, "error": f"outcome {result.value!r}"}
    return {"ok": True, "documents": len(result.value.documents)}


def main() -> None:
    metadata = CallMetadata().with_database(DatabaseAlias("default"))
    transport = SyncApplicationTransport.connect_driver_socket(
        os.environ["PG_DRIVER_SOCKET"], metadata, role=os.environ["PG_ROLE"]
    )
    try:
        client = GuaranteeSuiteClient(transport, AttemptBudget(3))
        report = {
            "three": search(client, os.environ["PG_ORG_THREE"], os.environ["PG_HEAD_THREE"], 3),
            "one": search(client, os.environ["PG_ORG_ONE"], os.environ["PG_HEAD_ONE"], 1),
        }
        print("pg-warming-report\t" + json.dumps(report), flush=True)
    finally:
        transport.close()


if __name__ == "__main__":
    main()
"#;
