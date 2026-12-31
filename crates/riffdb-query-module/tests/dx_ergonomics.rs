#![forbid(unsafe_code)]

//! Public-boundary proofs for ADR-0432 generated SDK ergonomics:
//! - TypeScript string-literal union types for contract enums across queries and commands
//! - Go snake_case `json:"..."` struct tags across entities, params, results, compact rows, and commands
//! - Rust `wire_uuid` using `as_chunks::<2>()` (clippy-clean on workspace toolchain)

use riffdb_contract_compiler::compile_contract_source;
use riffdb_query_module::{
    NamedQuerySource, QueryModule, QueryModuleCandidate, QueryModuleName, QueryModuleVersion,
    generate_go_application_client, generate_rust_application_client,
    generate_typescript_application_client,
};

const CONTRACT: &str = r#"
contract OrderDesk version 1 {
  enum OrderStatus { Open, Reserved, Fulfilled, Cancelled }

  entity PurchaseOrder {
    key (store_id: uuid, order_id: uuid)
    field status: OrderStatus
    field total_cents: i64
    field tags: list<string<32>, 16>
    index by_status (store_id, status, order_id)
  }

  aggregate Orders {
    root PurchaseOrder
    partition_by store_id
    conflict_key (store_id, order_id)
  }

  command CreateOrder {
    input req_key: string<128>
    input store_id: uuid
    input order_id: uuid
    input initial_status: OrderStatus
    input total_cents: i64
    input tags: list<string<32>, 16>
    idempotency_key req_key
    create PurchaseOrder(store_id, order_id) as order_row
      else AlreadyExists { order_id: order_id }
    set order_row.status = initial_status
    set order_row.total_cents = total_cents
    set order_row.tags = tags
    return Created {
      order_id: order_id,
      status: order_row.status,
      tags: order_row.tags
    }
  }
}
"#;

const QUERY_BY_STATUS: &str = r#"
query OrdersByStatus(
  $store_id: PurchaseOrder.store_id,
  $status: PurchaseOrder.status,
  $limit: Limit<100> = 25
) {
  many orders from PurchaseOrder
    where store_id == $store_id && status == $status
    order by order_id asc
    take $limit
  return Found {
    orders: orders {
      order_id
      status
      total_cents
      tags
    }
  }
  outcomes Found
}
"#;

fn compile_fixture() -> (riffdb_contract_ir::ContractBundle, QueryModule) {
    let contract = compile_contract_source(CONTRACT).expect("contract compiles");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("order_desk").expect("module name"),
        QueryModuleVersion::new(1).expect("version"),
        vec![NamedQuerySource::new("OrdersByStatus", QUERY_BY_STATUS).expect("query")],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &contract).expect("module compiles");
    (contract, module)
}

#[test]
fn generated_typescript_client_emits_enum_union_types_for_queries_and_commands() {
    let (contract, module) = compile_fixture();
    let ts = generate_typescript_application_client(&module, &contract, &[]);

    assert!(
        ts.contains(
            r#"export type OrderStatus = "Open" | "Reserved" | "Cancelled" | "Fulfilled";"#
        ),
        "expected exported OrderStatus union type in generated TypeScript client:\n{ts}"
    );
    assert!(
        ts.contains("readonly status: OrderStatus;"),
        "expected query params and results to type enum fields as OrderStatus:\n{ts}"
    );
    assert!(
        ts.contains("readonly initial_status: OrderStatus;"),
        "expected command input to type enum field as OrderStatus:\n{ts}"
    );
    assert!(
        ts.contains(r#"{ readonly outcome: "Created"; readonly tags: ReadonlyArray<string>; readonly status: OrderStatus; readonly order_id: string }"#),
        "expected command outcome to type enum field as OrderStatus:\n{ts}"
    );
}

fn collapse_spaces(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn generated_go_client_emits_snake_case_json_struct_tags() {
    let (contract, module) = compile_fixture();
    let go = generate_go_application_client(&module, &contract, &[]);
    let normalized = collapse_spaces(&go);

    for expected in [
        r#"StoreId string `json:"store_id"`"#,
        r#"OrderId string `json:"order_id"`"#,
        r#"Status OrderStatus `json:"status"`"#,
        r#"TotalCents int64 `json:"total_cents"`"#,
        r#"Outcome string `json:"outcome"`"#,
        r#"InitialStatus OrderStatus `json:"initial_status"`"#,
    ] {
        assert!(
            normalized.contains(expected),
            "expected Go struct tag `{expected}` in generated Go client:\n{go}"
        );
    }
}

#[test]
fn generated_rust_client_uses_clippy_clean_uuid_decoding() {
    let (contract, module) = compile_fixture();
    let rust = generate_rust_application_client(&module, &contract, &[]);

    assert!(
        !rust.contains("digits.chunks_exact(2)"),
        "generated Rust client must not trigger clippy::chunks_exact_to_as_chunks"
    );
    assert!(
        rust.contains("digits.as_chunks::<2>()"),
        "expected generated Rust client to decode UUID hex pairs with digits.as_chunks::<2>()"
    );
    assert!(
        !rust.contains("Ok(application_string(value)?)")
            && !rust.contains("Ok(decode_wire_string(value)?)")
            && !rust.contains("|value| application_string(value)")
            && !rust.contains("|value| decode_wire_string(value)")
            && rust.contains(".map(application_string)")
            && rust.contains(".map(decode_wire_string)"),
        "generated Rust list decoders must not trigger clippy::needless_question_mark or clippy::redundant_closure:\n{rust}"
    );
}

#[test]
fn generated_rust_client_types_contract_enum_fields_with_generated_enums() {
    let (contract, module) = compile_fixture();
    let rust = generate_rust_application_client(&module, &contract, &[]);

    for expected in [
        "pub status: OrderStatus,",
        "pub initial_status: OrderStatus,",
        "OrderStatus::from_name(",
    ] {
        assert!(
            rust.contains(expected),
            "expected typed Rust enum usage `{expected}` in generated Rust client:\n{rust}"
        );
    }
    assert!(
        !rust.contains("pub status: String,"),
        "generated Rust enum fields must not fall back to String:\n{rust}"
    );
    assert!(
        !rust.contains("pub initial_status: String,"),
        "generated Rust command input enum fields must not fall back to String:\n{rust}"
    );
}

#[test]
fn generated_go_client_tags_outer_result_wrappers_with_snake_case_json() {
    let (contract, module) = compile_fixture();
    let go = generate_go_application_client(&module, &contract, &[]);
    let normalized = collapse_spaces(&go);

    for expected in [
        r#"ContractLineage string `json:"contract_lineage"`"#,
        r#"ApplicationHead uint64 `json:"application_head"`"#,
        r#"NextCursor string `json:"next_cursor,omitempty"`"#,
        r#"CommitSequence *uint64 `json:"commit_sequence,omitempty"`"#,
        r#"Replayed bool `json:"replayed"`"#,
        r#"OutcomeURI string `json:"outcome_uri,omitempty"`"#,
    ] {
        assert!(
            normalized.contains(expected),
            "expected Go outer wrapper json tag `{expected}` in generated Go client:\n{go}"
        );
    }
}

#[test]
fn generated_go_client_emits_named_projection_rows_gofmt_and_error_details_json_tags() {
    use std::io::Write as _;
    use std::process::{Command, Stdio};

    let (contract, module) = compile_fixture();
    let go = generate_go_application_client(&module, &contract, &[]);

    // 1. Named exported struct for projected query rows (no anonymous inline struct { ... }).
    assert!(
        go.contains("type OrdersByStatusFoundOrdersRow struct {"),
        "expected named projected row struct OrdersByStatusFoundOrdersRow:\n{go}"
    );
    assert!(
        go.contains("[]OrdersByStatusFoundOrdersRow"),
        "expected OrdersByStatusFound.Orders to use []OrdersByStatusFoundOrdersRow:\n{go}"
    );
    assert!(
        !go.contains("[]struct {"),
        "generated Go client must not emit inline anonymous []struct {{ ... }} row types:\n{go}"
    );

    // 2. Generated Go client is gofmt-clean (multi-line structs/functions, zero gofmt diff).
    let mut child = Command::new("gofmt")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn gofmt");
    child
        .stdin
        .as_mut()
        .expect("stdin")
        .write_all(go.as_bytes())
        .expect("write go source to gofmt");
    let output = child.wait_with_output().expect("wait for gofmt");
    assert!(
        output.status.success(),
        "gofmt failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let formatted = String::from_utf8(output.stdout).expect("utf8 gofmt output");
    if formatted != go {
        let mut diffs = String::new();
        for (idx, (actual, expected)) in go.lines().zip(formatted.lines()).enumerate() {
            if actual != expected {
                diffs.push_str(&format!(
                    "line {}:\n  actual:   {actual:?}\n  expected: {expected:?}\n",
                    idx + 1
                ));
                if diffs.len() > 2000 {
                    break;
                }
            }
        }
        panic!(
            "generated Go client must be gofmt-clean (actual {} lines vs gofmt {} lines):\n{diffs}",
            go.lines().count(),
            formatted.lines().count()
        );
    }

    // 3. clients/go/runtime/runtime.go ErrorDetails has snake_case json tags.
    let runtime_go = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../clients/go/runtime/runtime.go"),
    )
    .expect("read runtime.go");
    for expected in [
        r#"`json:"code"`"#,
        r#"`json:"authorization_diagnostic,omitempty"`"#,
        r#"`json:"outcome_uncertain"`"#,
    ] {
        assert!(
            runtime_go.contains(expected),
            "expected ErrorDetails json tag {expected} in clients/go/runtime/runtime.go"
        );
    }
}

#[test]
fn typescript_driver_errors_match_generated_riffdb_application_error_instanceof() {
    let (contract, module) = compile_fixture();
    let ts = generate_typescript_application_client(&module, &contract, &[]);

    assert!(
        !ts.contains("import ") && !ts.contains("from \"@riffdb/application\""),
        "generated TypeScript client.ts must remain zero-import"
    );
    for expected in [
        r#"const RIFFDB_APPLICATION_ERROR = Symbol.for("riffdb.application.error");"#,
        "public static override [Symbol.hasInstance](value: unknown): value is RiffDbApplicationError",
        "Object.defineProperty(this, RIFFDB_APPLICATION_ERROR, { value: true });",
    ] {
        assert!(
            ts.contains(expected),
            "generated TypeScript client missing error parity snippet `{expected}`:\n{ts}"
        );
    }

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let driver_ts = std::fs::read_to_string(root.join("clients/typescript/runtime/src/driver.ts"))
        .expect("read driver.ts");
    assert!(
        driver_ts.contains(r#"Symbol.for("riffdb.application.error")"#)
            && driver_ts.contains("public static override [Symbol.hasInstance]"),
        "DriverApplicationError must share Symbol.for(\"riffdb.application.error\") and [Symbol.hasInstance]"
    );
    let index_ts = std::fs::read_to_string(root.join("clients/typescript/runtime/src/index.ts"))
        .expect("read index.ts");
    assert!(
        index_ts.contains("DriverApplicationError as RiffDbApplicationError"),
        "@riffdb/application must re-export DriverApplicationError as RiffDbApplicationError"
    );
}

#[test]
fn generated_python_client_accepts_anonymous_return_tokenized_text_query() {
    use riffdb_query_module::generate_python_application_client;

    const DOC_CONTRACT: &str = r#"
contract DocSearch version 1 {
  entity Document {
    key (organization_id: uuid, doc_id: uuid)
    field title: string<128>
    field body: string<2048>
    text_index search(
      (title weight 4, body weight 1),
      analyzer standard_v1,
      staleness_slo 60,
      replay_age_seconds 86400,
      replay_bytes 1073741824,
      replay_backlog 100000,
      result boolean_v1,
      max_terms 16,
      max_candidates 10000,
      max_results 1000
    )
  }

  aggregate Documents {
    root Document
    partition_by organization_id
    conflict_key (organization_id, doc_id)
  }
}
"#;

    const SEARCH_DOCS_QUERY: &str = r#"
query search_docs(
    $org: Document.organization_id,
    $query: Document.title,
    $limit: Limit<20>,
    $cursor: Cursor,
) {
    many docs from Document where docs.organization_id == $org
        matching(search, conjunction, $query, riff_bm25_v1)
        order by docs.doc_id asc
        take $limit after $cursor
    return { doc_id: docs.doc_id title: docs.title }
}
"#;

    let contract = compile_contract_source(DOC_CONTRACT).expect("doc contract compiles");
    let candidate = QueryModuleCandidate::new(
        QueryModuleName::new("doc_search").expect("module name"),
        QueryModuleVersion::new(1).expect("version"),
        vec![NamedQuerySource::new("search_docs", SEARCH_DOCS_QUERY).expect("query")],
    )
    .expect("candidate");
    let module = QueryModule::compile(candidate, &contract).expect("module compiles");

    let py = generate_python_application_client(&module, &contract, &[])
        .expect("anonymous-return tokenized text query must generate valid Python");
    assert!(
        py.contains("class SearchDocsResult:"),
        "expected SearchDocsResult dataclass:\n{py}"
    );
    assert!(
        !py.contains("SearchDocsResult: TypeAlias"),
        "single anonymous Result branch must not emit a duplicate SearchDocsResult TypeAlias:\n{py}"
    );

    let output = std::process::Command::new("python3")
        .args(["-c", "import ast, sys; ast.parse(sys.stdin.read())"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            child
                .stdin
                .take()
                .expect("stdin")
                .write_all(py.as_bytes())?;
            child.wait_with_output()
        })
        .expect("invoke python3 ast.parse");
    assert!(
        output.status.success(),
        "generated Python failed ast.parse: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
