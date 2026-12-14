#![forbid(unsafe_code)]

//! Nearest-step compilation shape, mandatory organization scope, and honest
//! scan-fuel accounting (VEC-005/VEC-006, fix round M7/S1).
//!
//! The WP-593 wiring landed with no test on this path: the compiler charged
//! K as the scan cost and the executor charged no fuel at all for a nearest
//! step. These tests pin the honest accounting on both sides and prove a
//! scopeless nearest query is uncompilable.

use std::collections::BTreeMap;

use riffdb_contract_compiler::compile_contract_source;
use riffdb_query_compiler::{PlannerDiagnosticCode, compile_query};
use riffdb_query_executor::{
    BoundPredicate, QueryExecutionError, QueryNearestPage, QueryParameters, QueryReadView,
    QueryRow, QueryScanPage, execute_in_snapshot,
};
use riffdb_query_ir::{
    MAX_QUERY_SCANNED_ROWS, QueryAccessKind, QueryAccessStep, QueryDiagnosticCode, SymbolicCatalog,
    resolve_query_surface,
};
use riffdb_riffql_syntax::{Span, parse_query};
use riffdb_types::{CanonicalValue, CanonicalVector};

const CONTRACT: &str = r#"
contract Docs version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    field body: string<65536>
    field nearest: u64
    vector_field embedding(3, cosine, (title, body), staleness_slo 60, model "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000)
    index by_doc (org_id, doc_id)
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
}
"#;

const NEAREST_QUERY: &str = r#"
query SimilarDocuments(
    $org_id: Document.org_id,
    $query_vec: Document.embedding,
) {
    source projected Document.embedding
    freshness available

    many results from Document
        where org_id == $org_id
        nearest(embedding, $query_vec, 10)
    return Found { results: results { title } }
    outcomes Found
}
"#;

/// The same query as `NEAREST_QUERY` with EXACTLY ONE difference: the
/// predicate field is `doc_id` instead of the partition field `org_id`. The
/// parameter list, nearest clause, return shape, and outcomes are identical,
/// and `doc_id == $org_id` type-checks (both sides are uuid) — so the ONLY
/// check that can reject this query is the partition-route check, and the
/// test below asserts its typed code and span rather than a bare `is_err()`.
/// (Omitting `where` entirely is already a parse error, an even earlier
/// unrepresentability.)
const SCOPELESS_NEAREST_QUERY: &str = r#"
query SimilarDocuments(
    $org_id: Document.org_id,
    $query_vec: Document.embedding,
) {
    source projected Document.embedding
    freshness available

    many results from Document
        where doc_id == $org_id
        nearest(embedding, $query_vec, 10)
    return Found { results: results { title } }
    outcomes Found
}
"#;

fn nearest_program() -> riffdb_query_ir::QueryAccessProgramV1 {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    compile_query(&parse_query(NEAREST_QUERY).expect("parse"), &catalog).expect("program")
}

/// The compiled plan carries the Nearest access kind with the declared K,
/// and the program-level organization scope every access kind shares: a
/// non-empty partition parameter routing the whole query to one org.
#[test]
fn nearest_program_carries_k_and_the_mandatory_partition_parameter() {
    let program = nearest_program();
    assert!(
        !program.partition_parameter().is_empty(),
        "every program carries exactly one partition (org) parameter"
    );
    assert_eq!(program.partition_parameter(), "org_id");
    let step = &program.steps()[0];
    match step.access() {
        QueryAccessKind::Nearest {
            vector_field,
            vector_parameter,
            k,
        } => {
            assert_eq!(vector_field, "embedding");
            assert_eq!(vector_parameter, "query_vec");
            assert_eq!(*k, 10);
        }
        other => panic!("expected a Nearest access kind, found {other:?}"),
    }
}

/// VEC-006: organization scope is unrepresentable to omit. A nearest query
/// without the partition predicate does not compile — there is no scopeless
/// plan to execute (M7). The query differs from the compilable control in
/// its predicate field ONLY, and the assertion pins the partition-route
/// diagnostic (`NonLocal`) and its span: a rejection from any other cause
/// (parameter resolution, index selection, typing) fails this test.
#[test]
fn scopeless_nearest_query_is_uncompilable() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let diagnostics = compile_query(
        &parse_query(SCOPELESS_NEAREST_QUERY).expect("parse"),
        &catalog,
    )
    .expect_err("a nearest query without an org-scope (partition) predicate must be rejected");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), PlannerDiagnosticCode::NonLocal);
    assert_eq!(
        diagnostic.summary(),
        "query access is not routed by an exact partition parameter"
    );
    let predicate = "doc_id == $org_id";
    let start = SCOPELESS_NEAREST_QUERY
        .find(predicate)
        .expect("predicate text present") as u32;
    assert_eq!(
        diagnostic.primary(),
        Span {
            start,
            end: start + predicate.len() as u32,
        },
        "the diagnostic points at the non-partition predicate"
    );
}

#[test]
// req: QRY-001, VEC-006, VEC-007
fn projected_nearest_refuses_open_lower_bound_at_the_predicate() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let predicate = "org_id == $org_id && nearest > $floor";
    let query = NEAREST_QUERY
        .replace(
            "$query_vec: Document.embedding,",
            "$query_vec: Document.embedding, $floor: Document.nearest,",
        )
        .replace("org_id == $org_id", predicate);
    let diagnostics = compile_query(&parse_query(&query).expect("parse"), &catalog)
        .expect_err("only inclusive lower bounds can be pushed down");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), PlannerDiagnosticCode::Cardinality);
    assert_eq!(
        diagnostic.summary(),
        "projected nearest requires typed equality or half-open range parameters"
    );
    let start = query.find(predicate).expect("predicate") as u32;
    assert_eq!(
        diagnostic.primary(),
        Span {
            start,
            end: start + predicate.len() as u32
        }
    );
}

/// S1 static side: a nearest step charges the partition-scan ceiling as its
/// scan cost, not K. Charging K under-billed a whole-partition scan by
/// orders of magnitude.
#[test]
fn nearest_static_cost_charges_the_partition_scan_ceiling_not_k() {
    let program = nearest_program();
    assert_eq!(
        program.cost().scanned_index_rows(),
        riffdb_types::MAX_EXACT_VECTOR_PARTITION_ROWS_V1,
        "static scan charge must be the partition-scan ceiling"
    );
    assert!(program.cost().scanned_index_rows() > 10, "and never just K");
}

struct NearestView {
    rows: Vec<QueryRow>,
    scanned_rows: u64,
    reported_calls: usize,
    received_k: Option<u32>,
}

impl QueryReadView for NearestView {
    type Error = ();

    fn fault(&self, (): &Self::Error) -> riffdb_query_executor::QueryBackendFault {
        riffdb_query_executor::QueryBackendFault::Integrity
    }

    fn application_head(&self) -> u64 {
        1
    }

    fn point(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<Option<QueryRow>, Self::Error> {
        Err(())
    }

    fn dependent_point_batch(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[Vec<BoundPredicate>],
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<Vec<Option<QueryRow>>, Self::Error> {
        Err(())
    }

    fn scan(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        _limit: u64,
        _after: Option<&[u8]>,
        _after_inclusive: bool,
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<QueryScanPage, Self::Error> {
        Err(())
    }

    fn nearest(
        &mut self,
        _step: &QueryAccessStep,
        _predicates: &[BoundPredicate],
        k: u32,
        _policy: &riffdb_policy::PolicyScopedView,
    ) -> Result<QueryNearestPage, Self::Error> {
        self.reported_calls += 1;
        self.received_k = Some(k);
        Ok(QueryNearestPage {
            rows: self.rows.clone(),
            scanned_rows: self.scanned_rows,
        })
    }
}

fn parameters() -> QueryParameters {
    QueryParameters::checked(BTreeMap::from([
        ("org_id".to_owned(), CanonicalValue::Uuid([1; 16])),
        (
            "query_vec".to_owned(),
            CanonicalValue::Vector(CanonicalVector::new(vec![1.0, 0.0, 0.0]).expect("finite")),
        ),
    ]))
    .expect("parameters")
}

fn parameters_with_k_value(value: CanonicalValue) -> QueryParameters {
    QueryParameters::checked(BTreeMap::from([
        ("org_id".to_owned(), CanonicalValue::Uuid([1; 16])),
        (
            "query_vec".to_owned(),
            CanonicalValue::Vector(CanonicalVector::new(vec![1.0, 0.0, 0.0]).expect("finite")),
        ),
        ("k".to_owned(), value),
    ]))
    .expect("parameters with k")
}

fn parameters_with_k(k: u64) -> QueryParameters {
    parameters_with_k_value(CanonicalValue::U64(k))
}

fn result_row() -> QueryRow {
    QueryRow::checked(
        "Document".to_owned(),
        BTreeMap::from([(
            "title".to_owned(),
            CanonicalValue::string("doc").expect("s"),
        )]),
    )
    .expect("row")
}

fn unprotected(program: &riffdb_query_ir::QueryAccessProgramV1) -> riffdb_policy::PolicyScopedView {
    riffdb_policy::PolicyScopedView::test_unprotected_fixture(
        program.steps().iter().map(|step| step.internal_entity_id()),
    )
}

/// S1 runtime side (within budget): the adapter's honest scan count is
/// charged against fuel and the query succeeds.
#[test]
fn nearest_execution_charges_reported_scan_work_and_succeeds_within_budget() {
    let program = nearest_program();
    let mut view = NearestView {
        rows: vec![result_row()],
        scanned_rows: riffdb_types::MAX_EXACT_VECTOR_PARTITION_ROWS_V1,
        reported_calls: 0,
        received_k: None,
    };
    let snapshot = execute_in_snapshot(&program, &parameters(), &mut view, &unprotected(&program))
        .expect("a full-ceiling scan is funded by the honest static charge");
    assert_eq!(view.reported_calls, 1);
    assert_eq!(view.received_k, Some(10));
    drop(snapshot);
}

/// S1 runtime side (beyond budget): an adapter reporting a scan above the
/// physical ceiling is a typed refusal, never accepted silently.
#[test]
fn nearest_execution_refuses_scans_beyond_the_ceiling() {
    let program = nearest_program();
    let mut view = NearestView {
        rows: vec![result_row()],
        scanned_rows: MAX_QUERY_SCANNED_ROWS + 1,
        reported_calls: 0,
        received_k: None,
    };
    let error = execute_in_snapshot(&program, &parameters(), &mut view, &unprotected(&program))
        .expect_err("an over-ceiling scan must be refused");
    assert!(matches!(error, QueryExecutionError::BoundExceeded));
}

/// More rows than K (or than the scan itself examined) is a bound violation.
#[test]
fn nearest_execution_refuses_more_rows_than_k() {
    let program = nearest_program();
    let mut view = NearestView {
        rows: (0..11).map(|_| result_row()).collect(),
        scanned_rows: 11,
        reported_calls: 0,
        received_k: None,
    };
    let error = execute_in_snapshot(&program, &parameters(), &mut view, &unprotected(&program))
        .expect_err("more rows than K must be refused");
    assert!(matches!(error, QueryExecutionError::BoundExceeded));
}

const PARAMETERIZED_NEAREST_QUERY: &str = r#"
query SimilarDocuments(
    $org_id: Document.org_id,
    $query_vec: Document.embedding,
    $k: Limit<499>,
) {
    source projected Document.embedding
    freshness available

    many results from Document
        where org_id == $org_id
        nearest(embedding, $query_vec, $k)
    return Found { results: results { title } }
    outcomes Found
}
"#;

fn parameterized_nearest_program() -> riffdb_query_ir::QueryAccessProgramV1 {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    compile_query(
        &parse_query(PARAMETERIZED_NEAREST_QUERY).expect("parse"),
        &catalog,
    )
    .expect("parameterized nearest program")
}

/// A typed Limit parameter retains its runtime binding while the durable
/// nearest access carries the compiler-proven 499 maximum.
#[test]
fn parameterized_nearest_k_499_compiles_binds_and_executes() {
    let program = parameterized_nearest_program();
    assert!(
        program.cursor_page_cardinality_parameters().is_empty(),
        "nearest K remains cursor-identity-bearing even when it uses Limit"
    );
    let step = &program.steps()[0];
    assert_eq!(step.maximum_rows(), 499);
    assert_eq!(
        step.row_limit(),
        &riffdb_query_ir::QueryRowLimit::BoundedParameter {
            name: "k".to_owned(),
            maximum: 499,
            default: None,
        }
    );
    match step.access() {
        QueryAccessKind::Nearest { k, .. } => assert_eq!(*k, 499),
        other => panic!("expected a Nearest access kind, found {other:?}"),
    }

    let mut view = NearestView {
        rows: vec![result_row()],
        scanned_rows: 1,
        reported_calls: 0,
        received_k: None,
    };
    execute_in_snapshot(
        &program,
        &parameters_with_k(499),
        &mut view,
        &unprotected(&program),
    )
    .expect("k = 499 is accepted and executed");
    assert_eq!(view.reported_calls, 1);
    assert_eq!(view.received_k, Some(499));
}

/// Invalid runtime K values are typed input refusals before nearest storage
/// work begins.
#[test]
fn parameterized_nearest_k_zero_and_500_are_refused_before_backend_work() {
    let program = parameterized_nearest_program();
    for k in [0, 500] {
        let mut view = NearestView {
            rows: vec![result_row()],
            scanned_rows: 1,
            reported_calls: 0,
            received_k: None,
        };
        let error = execute_in_snapshot(
            &program,
            &parameters_with_k(k),
            &mut view,
            &unprotected(&program),
        )
        .expect_err("an out-of-bound runtime k must be refused");
        assert_eq!(
            error,
            QueryExecutionError::InvalidParameter {
                parameter: "k".to_owned(),
            }
        );
        assert_eq!(view.reported_calls, 0, "k = {k} reached the backend");
        assert_eq!(view.received_k, None);
    }
}

#[test]
fn parameterized_nearest_negative_k_is_a_caller_error_before_backend_work() {
    let program = parameterized_nearest_program();
    let mut view = NearestView {
        rows: vec![result_row()],
        scanned_rows: 1,
        reported_calls: 0,
        received_k: None,
    };
    let error = execute_in_snapshot(
        &program,
        &parameters_with_k_value(CanonicalValue::I64(-1)),
        &mut view,
        &unprotected(&program),
    )
    .expect_err("negative runtime k must be refused as caller input");
    assert_eq!(
        error,
        QueryExecutionError::InvalidParameter {
            parameter: "k".to_owned(),
        }
    );
    assert_eq!(view.reported_calls, 0, "negative k reached the backend");
    assert_eq!(view.received_k, None);
}

#[test]
fn parameterized_nearest_mistyped_k_is_a_caller_error_before_backend_work() {
    let program = parameterized_nearest_program();
    let mut view = NearestView {
        rows: vec![result_row()],
        scanned_rows: 1,
        reported_calls: 0,
        received_k: None,
    };
    let error = execute_in_snapshot(
        &program,
        &parameters_with_k_value(CanonicalValue::Bool(true)),
        &mut view,
        &unprotected(&program),
    )
    .expect_err("mistyped runtime k must be refused as caller input");
    assert_eq!(
        error,
        QueryExecutionError::InvalidParameter {
            parameter: "k".to_owned(),
        }
    );
    assert_eq!(view.reported_calls, 0, "mistyped k reached the backend");
    assert_eq!(view.received_k, None);
}

// ─── K ceiling (S2/N14): K inherits the 65,534 page-take ceiling ───

fn nearest_query_with_k(k: &str) -> String {
    NEAREST_QUERY.replace(
        "nearest(embedding, $query_vec, 10)",
        &format!("nearest(embedding, $query_vec, {k})"),
    )
}

/// K at the ceiling compiles: 499 is the maximum page bound, and the
/// compiled step carries it verbatim.
#[test]
fn nearest_k_at_the_499_ceiling_compiles() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let program = compile_query(
        &parse_query(&nearest_query_with_k("499")).expect("parse"),
        &catalog,
    )
    .expect("k = 499 is within the page-take ceiling");
    match program.steps()[0].access() {
        QueryAccessKind::Nearest { k, .. } => assert_eq!(*k, 499),
        other => panic!("expected a Nearest access kind, found {other:?}"),
    }
}

/// K one past the ceiling is refused with a typed diagnostic at the K token
/// (previously enforced but unpinned: every nearest test used k = 10, so
/// nothing would red if the nearest binding stopped inheriting the ceiling).
#[test]
fn nearest_k_over_the_global_ceiling_is_a_typed_refusal() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let source = nearest_query_with_k("65535");
    let document = parse_query(&source).expect("parse");

    // The resolver names the exact bound, code, and K-token span.
    let diagnostics =
        resolve_query_surface(&document, &catalog).expect_err("k = 65535 must be refused");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), QueryDiagnosticCode::ArtifactLimit);
    assert_eq!(
        diagnostic.summary(),
        "nearest k exceeds the maximum page bound of 65534 (K is the binding's checked page bound and shares the take ceiling)"
    );
    let start = source.find(", 65535)").expect("k literal present") as u32 + 2;
    assert_eq!(
        diagnostic.primary(),
        Span {
            start,
            end: start + 5,
        },
        "the diagnostic points at the K literal"
    );

    // The public front door refuses the same query.
    assert!(
        compile_query(&document, &catalog).is_err(),
        "compile_query must refuse k = 65535"
    );

    // And a colossal K is refused identically, not accepted with saturation.
    assert!(
        compile_query(
            &parse_query(&nearest_query_with_k("1000000")).expect("parse"),
            &catalog,
        )
        .is_err(),
        "compile_query must refuse k = 1_000_000"
    );
}

/// K = 0 never reaches the resolver: it is a parse error.
#[test]
fn nearest_k_zero_is_rejected_at_parse() {
    assert!(
        parse_query(&nearest_query_with_k("0")).is_err(),
        "k = 0 must be rejected at parse"
    );
}

/// A contract field named `nearest` is queryable end-to-end. The contract
/// language never reserved the word, so `field nearest: u64` is legal;
/// RiffQL previously hard-reserved it, making the field unnameable in any
/// query — the one genuine contract/query keyword collision.
#[test]
fn contract_field_named_nearest_is_queryable() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let source = r#"
query NearestField(
    $org_id: Document.org_id,
    $doc_id: Document.doc_id,
) {
    one doc from Document
        where org_id == $org_id && doc_id == $doc_id
        else NotFound
    return Found { doc: doc { nearest } }
    outcomes Found | NotFound
}
"#;
    compile_query(&parse_query(source).expect("parse"), &catalog)
        .expect("a field named nearest compiles through the full query pipeline");
}

// ─── Production source boundary ───

/// A historical two-step nearest shape. Production projected nearest is
/// intentionally a single-provider query and cannot silently mix its derived
/// snapshot with an authoritative listing.
const LISTING_AND_NEAREST_QUERY: &str = r#"
query ListingAndSimilar(
    $org_id: Document.org_id,
    $query_vec: Document.embedding,
) {
    source projected Document.embedding
    freshness available

    many listing from Document
        where org_id == $org_id
        order by doc_id asc
        take 5
    many results from Document
        where org_id == $org_id
        nearest(embedding, $query_vec, 10)
    return Found { listing: listing { title }, results: results { title } }
    outcomes Found
}
"#;

#[test]
fn projected_nearest_rejects_mixed_authoritative_bindings() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let diagnostics = compile_query(
        &parse_query(LISTING_AND_NEAREST_QUERY).expect("parse"),
        &catalog,
    )
    .expect_err("mixed authoritative/projected bindings must fail closed");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), PlannerDiagnosticCode::Cardinality);
    assert_eq!(
        diagnostic.summary(),
        "projected nearest requires exactly one nearest collection binding and no aggregates"
    );
}

#[test]
fn production_nearest_requires_an_explicit_projected_source() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let source = NEAREST_QUERY.replace(
        "    source projected Document.embedding\n    freshness available\n\n",
        "",
    );
    let diagnostics = compile_query(&parse_query(&source).expect("parse"), &catalog)
        .expect_err("source-less nearest must fail closed");
    assert_eq!(
        diagnostics.as_slice()[0].code(),
        PlannerDiagnosticCode::Unindexed
    );
    assert_eq!(
        diagnostics.as_slice()[0].summary(),
        "production nearest requires an explicit projected source and freshness policy"
    );
}

#[test]
fn projected_source_must_match_the_ranked_vector_field_exactly() {
    let bundle = compile_contract_source(CONTRACT).expect("vector contract compiles");
    let catalog = SymbolicCatalog::from_bundle(&bundle).expect("catalog");
    let source = NEAREST_QUERY.replace(
        "source projected Document.embedding",
        "source projected Document.title",
    );
    let diagnostics = compile_query(&parse_query(&source).expect("parse"), &catalog)
        .expect_err("mismatched projected source must fail closed");
    assert_eq!(
        diagnostics.as_slice()[0].code(),
        PlannerDiagnosticCode::Unindexed
    );
    assert_eq!(
        diagnostics.as_slice()[0].summary(),
        "projected source does not match the nearest entity and vector field"
    );
}
