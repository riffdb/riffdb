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

#[test]
fn generated_go_client_emits_snake_case_json_struct_tags() {
    let (contract, module) = compile_fixture();
    let go = generate_go_application_client(&module, &contract, &[]);

    for expected in [
        r#"StoreId string `json:"store_id"`"#,
        r#"OrderId string `json:"order_id"`"#,
        r#"Status OrderStatus `json:"status"`"#,
        r#"TotalCents int64 `json:"total_cents"`"#,
        r#"Outcome string `json:"outcome"`"#,
        r#"InitialStatus OrderStatus `json:"initial_status"`"#,
    ] {
        assert!(
            go.contains(expected),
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

    for expected in [
        r#"ContractLineage string `json:"contract_lineage"`"#,
        r#"ApplicationHead uint64 `json:"application_head"`"#,
        r#"NextCursor string `json:"next_cursor,omitempty"`"#,
        r#"CommitSequence *uint64 `json:"commit_sequence,omitempty"`"#,
        r#"Replayed bool `json:"replayed"`"#,
        r#"OutcomeURI string `json:"outcome_uri,omitempty"`"#,
    ] {
        assert!(
            go.contains(expected),
            "expected Go outer wrapper json tag `{expected}` in generated Go client:\n{go}"
        );
    }
}
