//! Parser safety-boundary and diagnostic identity tests.

use riffdb_riffql_syntax::{
    DiagnosticCode, MAX_EXPRESSION_DEPTH, MAX_NESTING, MAX_SOURCE_BYTES, Span, format_query,
    parse_query, parse_query_bytes,
};

#[test]
fn source_utf8_identifier_and_positive_many_bounds_fail_closed() {
    let oversized = " ".repeat(MAX_SOURCE_BYTES + 1);
    assert_code(&oversized, DiagnosticCode::SourceTooLong);

    let invalid_utf8 = parse_query_bytes(&[0xff]).expect_err("invalid UTF-8");
    assert_eq!(
        invalid_utf8.as_slice()[0].code(),
        DiagnosticCode::InvalidToken
    );

    let oversized_name = "x".repeat(257);
    assert_code(
        &format!("query {oversized_name}() {{ return {{ value }} }}"),
        DiagnosticCode::InvalidToken,
    );

    assert_code(
        "query Zero() { many rows from Ticket where active == true take 0 return { rows } }",
        DiagnosticCode::UnexpectedToken,
    );
}

#[test]
fn diagnostic_output_is_value_free_and_source_spanned() {
    let source =
        "query Secret() { many rows from Ticket where password == \"canary\" return { rows } }";
    let diagnostics = parse_query(source).expect_err("unbounded many");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), DiagnosticCode::UnboundedMany);
    assert!(diagnostic.span().end > diagnostic.span().start);
    assert!(!diagnostic.summary().contains("canary"));
    assert!(!diagnostic.help().unwrap_or_default().contains("canary"));
}

#[test]
fn nested_set_types_respect_the_parser_nesting_limit() {
    let source = |depth: usize| {
        format!(
            "query Search($values: {}u64{}) {{ many rows from Ticket where active == true take 1 return {{ rows }} }}",
            "Set<".repeat(depth),
            ">".repeat(depth),
        )
    };
    parse_query(&source(MAX_NESTING)).expect("the nesting limit is inclusive");

    let diagnostics = parse_query(&source(MAX_NESTING + 1)).expect_err("over the nesting limit");
    let diagnostic = &diagnostics.as_slice()[0];
    assert_eq!(diagnostic.code(), DiagnosticCode::NestingTooDeep);
    assert_eq!(diagnostic.summary(), "RiffQL nesting limit exceeded");
    assert_eq!(
        diagnostic.span(),
        Span {
            start: 153,
            end: 154
        }
    );
}

fn predicate_query(predicate: &str) -> String {
    format!(
        "query Q($organization_id: Ticket.organization_id) {{ many rows from Ticket where {predicate} take 1 return {{ rows }} }}"
    )
}

fn conjunction(terms: usize) -> String {
    let mut predicate = String::from("organization_id == $organization_id");
    for index in 1..terms {
        predicate.push_str(&format!(" && title != \"t{index}\""));
    }
    predicate
}

/// Runs `check` on a 2 MiB thread, the stack of an async worker that compiles
/// submitted queries.
fn on_worker_stack(check: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(check)
        .expect("spawn parser thread")
        .join()
        .expect("bounded expression parsing does not panic");
}

/// An expression tree is at most `MAX_EXPRESSION_DEPTH` levels deep, counting
/// a leaf as one and each operator as one more, so 31 conjoined comparisons
/// are exactly 32 levels. A longer chain is refused with `RDB-QS006` spanning
/// the expression that crossed the bound.
// req: RQL-001, RQL-005
#[test]
fn expression_depth_is_bounded_at_the_parser() {
    on_worker_stack(|| {
        assert_eq!(MAX_EXPRESSION_DEPTH, 32);
        let at_bound = predicate_query(&conjunction(31));
        let document = parse_query(&at_bound).expect("31 comparisons are 32 levels");
        let canonical = format_query(&document);
        assert_eq!(
            format_query(&parse_query(&canonical).expect("canonical reparses")),
            canonical
        );

        let past = predicate_query(&conjunction(32));
        let diagnostics = parse_query(&past).expect_err("32 comparisons are 33 levels");
        let diagnostic = &diagnostics.as_slice()[0];
        assert_eq!(diagnostic.code(), DiagnosticCode::NestingTooDeep);
        assert_eq!(diagnostic.code().as_str(), "RDB-QS006");
        assert_eq!(
            diagnostic.summary(),
            "RiffQL expression depth limit exceeded"
        );
        let start = past.find("organization_id ==").expect("predicate") as u32;
        let end = start + conjunction(32).len() as u32;
        assert_eq!(diagnostic.span(), Span { start, end });

        // An 8,000-term chain, inside the source and token bounds, is refused
        // the same way rather than built as an 8,000-level tree.
        let long = predicate_query(&conjunction(8_000));
        assert!(long.len() < MAX_SOURCE_BYTES);
        assert_code(&long, DiagnosticCode::NestingTooDeep);
    });
}

/// Parentheses add no level; `is null`, `exists` and a `when` presence guard
/// each add one, exactly as the tree they build.
// req: RQL-001
#[test]
fn expression_depth_counts_tree_levels_not_parentheses() {
    on_worker_stack(|| {
        let parenthesized = format!("({})", conjunction(31));
        parse_query(&predicate_query(&parenthesized)).expect("parentheses add no level");

        let guarded = format!("when $organization_id {{ {} }}", conjunction(30));
        parse_query(&predicate_query(&guarded)).expect("guard over 31 levels is 32");
        let guarded = format!("when $organization_id {{ {} }}", conjunction(31));
        assert_code(&predicate_query(&guarded), DiagnosticCode::NestingTooDeep);

        let null_chain = |tests: usize| {
            let mut predicate = String::from("organization_id == $organization_id");
            for _ in 0..tests {
                predicate.push_str(" && assignee_id is null");
            }
            predicate
        };
        // Each `assignee_id is null` is two levels, like a comparison.
        parse_query(&predicate_query(&null_chain(30))).expect("32 levels");
        assert_code(
            &predicate_query(&null_chain(31)),
            DiagnosticCode::NestingTooDeep,
        );
    });
}

fn assert_code(source: &str, expected: DiagnosticCode) {
    let diagnostics = parse_query(source).expect_err("source must reject");
    assert_eq!(diagnostics.as_slice()[0].code(), expected);
}
