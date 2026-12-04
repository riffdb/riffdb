//! The canonical formatter's output is always accepted by the parser.
//!
//! Module compilation reparses the canonical spelling of every accepted query,
//! so a string the lexer admits but the formatter cannot spell would refuse a
//! valid query with a diagnostic located in text the author never wrote.

use riffdb_riffql_syntax::{Expression, Literal, format_query, parse_query};

fn query_with_literal(literal: &str) -> String {
    format!(
        "query Q($organization_id: Ticket.organization_id) {{ many rows from Ticket where organization_id == $organization_id && title == \"{literal}\" take 1 return {{ rows }} }}"
    )
}

fn title_literal(source: &str) -> String {
    let document = parse_query(source).expect("source parses");
    let Expression::Binary { right, .. } = &document.body.bindings[0].predicate.value else {
        panic!("conjunction");
    };
    let Expression::Binary { right, .. } = &right.value else {
        panic!("title comparison");
    };
    let Expression::Literal(Literal::String(value)) = &right.value else {
        panic!("string literal");
    };
    value.clone()
}

/// Every escape the lexer accepts, every printable ASCII character, DEL, and
/// characters outside the Basic Multilingual Plane and line/paragraph
/// separators survive format then reparse with the same value, and formatting
/// is idempotent.
// req: RQL-001
#[test]
fn every_lexer_string_survives_canonical_formatting() {
    let mut spellings: Vec<(String, String)> = [
        (r#"\""#, "\""),
        (r"\\", "\\"),
        (r"\/", "/"),
        (r"\b", "\u{0008}"),
        (r"\f", "\u{000c}"),
        (r"\n", "\n"),
        (r"\r", "\r"),
        (r"\t", "\t"),
    ]
    .into_iter()
    .map(|(escape, value)| (escape.to_owned(), value.to_owned()))
    .collect();
    for character in (0x20_u8..=0x7f).map(char::from) {
        if character != '"' && character != '\\' {
            spellings.push((character.to_string(), character.to_string()));
        }
    }
    for character in ['\u{00e9}', '\u{2028}', '\u{2029}', '\u{feff}', '\u{1f600}'] {
        spellings.push((character.to_string(), character.to_string()));
    }
    for (spelling, value) in spellings {
        let source = query_with_literal(&format!("a{spelling}b"));
        assert_eq!(title_literal(&source), format!("a{value}b"), "{spelling:?}");
        let canonical = format_query(&parse_query(&source).expect("source parses"));
        let reparsed = parse_query(&canonical)
            .unwrap_or_else(|error| panic!("canonical {spelling:?} does not reparse: {error:?}"));
        assert_eq!(
            title_literal(&canonical),
            format!("a{value}b"),
            "{spelling:?}"
        );
        assert_eq!(format_query(&reparsed), canonical, "{spelling:?}");
    }
}
