#![forbid(unsafe_code)]

//! Reactive grammar-v1 acceptance tests.

use riffdb_reactive_syntax::{DiagnosticCode, format_module, parse_module};

const SOURCE: &str = r#"
reactive TicketDeskReactive version 1 {
  stream TicketActivity($organization_id: UUID, $minimum_priority: I64) {
    partition (organization_id = $organization_id);
    event TicketCreated select (ticket_id, title, priority);
    event TicketReprioritized select (ticket_id, priority);
    where event.priority >= $minimum_priority;
  }
  watch OpenTickets($organization_id: UUID) query OpenTicketsPage updates patch;
  subscription TriageTicket($organization_id: UUID) {
    stream TicketActivity(organization_id = $organization_id, minimum_priority = 0);
    hydrate ticket query TicketById(organization_id = $organization_id, ticket_id = event.ticket_id);
    reaction assign command AssignTicket;
    limits {
      batch 4;
      in_flight 4;
      lease_seconds 60;
    }
  }
}
"#;

#[test]
fn canonical_format_is_parse_format_parse_stable() {
    let parsed = parse_module(SOURCE).expect("reactive source");
    let canonical = format_module(&parsed);
    let reparsed = parse_module(&canonical).expect("canonical reactive source");
    assert_eq!(format_module(&reparsed), canonical);
    assert_eq!(parsed.streams()[0].events().len(), 2);
    assert_eq!(parsed.subscriptions()[0].limits().lease_seconds(), 60);
}

#[test]
fn duplicate_operation_and_unsafe_limits_fail_with_spans() {
    let duplicate = SOURCE.replace("watch OpenTickets", "watch TicketActivity");
    let diagnostic = parse_module(&duplicate).expect_err("duplicate operation")[0];
    assert_eq!(diagnostic.code(), DiagnosticCode::DuplicateName);
    assert!(diagnostic.span().end() > diagnostic.span().start());

    let excessive = SOURCE.replace("batch 4", "batch 9");
    assert_eq!(
        parse_module(&excessive).expect_err("bounded batch")[0].code(),
        DiagnosticCode::LimitExceeded
    );
}

#[test]
fn unsupported_forms_do_not_fall_through_to_an_ambient_language() {
    let source = "reactive X version 1 { sql Anything() {} }";
    assert_eq!(
        parse_module(source).expect_err("no SQL escape")[0].code(),
        DiagnosticCode::UnsupportedForm
    );
}

/// A predicate is at most `MAX_PREDICATE_DEPTH` levels deep: an operand is one
/// level and each comparison, `&&` or `||` one more. A chain one comparison
/// longer is refused at its span instead of being built as a tree every later
/// walker recurses over. Both run on a 2 MiB thread, an async worker's stack.
// req: RQL-001
#[test]
fn predicate_depth_is_bounded_at_the_parser() {
    let chain = |comparisons: usize| {
        let predicate = vec!["event.priority >= $minimum_priority"; comparisons].join(" && ");
        SOURCE.replace(
            "where event.priority >= $minimum_priority;",
            &format!("where {predicate};"),
        )
    };
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            // A comparison is two levels and each `&&` adds one: 31 comparisons
            // are exactly 32 levels.
            assert_eq!(riffdb_reactive_syntax::MAX_PREDICATE_DEPTH, 32);
            let at_bound = parse_module(&chain(31)).expect("predicate at the depth bound");
            let canonical = format_module(&at_bound);
            assert_eq!(
                format_module(&parse_module(&canonical).expect("canonical source")),
                canonical
            );

            let source = chain(32);
            let diagnostics = parse_module(&source).expect_err("predicate past the depth bound");
            assert_eq!(diagnostics.len(), 1);
            let diagnostic = diagnostics[0];
            assert_eq!(diagnostic.code(), DiagnosticCode::LimitExceeded);
            let start = source
                .find("event.priority >= $minimum_priority &&")
                .expect("chain");
            assert_eq!(diagnostic.span().start() as usize, start);
            let end = start
                + vec!["event.priority >= $minimum_priority"; 32]
                    .join(" && ")
                    .len();
            assert_eq!(diagnostic.span().end() as usize, end);

            // Thousands of chained terms stay inside the node bound but are
            // refused at the same depth, never recursed over.
            let long = chain(1_000);
            assert_eq!(
                parse_module(&long).expect_err("long chain")[0].code(),
                DiagnosticCode::LimitExceeded
            );
        })
        .expect("spawn parser thread")
        .join()
        .expect("bounded predicate parsing does not panic");
}
