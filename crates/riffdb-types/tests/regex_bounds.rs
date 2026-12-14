//! Bounded regex compilation and mandatory gram proofs.
#![forbid(unsafe_code)]

use riffdb_types::{
    CompiledLongPatternV1, LongPatternErrorV1, LongPatternOperatorV1, LongPatternProfileV1,
};

fn regex(source: &str) -> Result<CompiledLongPatternV1, LongPatternErrorV1> {
    CompiledLongPatternV1::compile(
        LongPatternOperatorV1::MatchesRegex,
        LongPatternProfileV1::BinaryUtf8V1,
        source,
    )
}

#[test]
// req: QRY-001, PRJ-004
fn mandatory_trigrams_include_repeated_literal_minimums() {
    let pattern = regex("a{3,5}").unwrap();
    assert_eq!(pattern.mandatory_grams(), &[*b"aaa"]);
    assert_eq!(pattern.find_first_match_span("éaaaa!"), Some((2, 6)));
    assert!(regex("a{2,5}").unwrap().mandatory_grams().is_empty());
    assert!(regex("(abc|xyz)").unwrap().mandatory_grams().is_empty());
    let exact = regex("^ba{2}d$").unwrap();
    assert_eq!(exact.mandatory_grams(), &[*b"aad", *b"baa"]);
    assert!(exact.matches_source("baad"));
    assert!(!exact.matches_source("baaad"));
}

#[test]
// req: QRY-001
fn regex_nesting_and_compiled_state_are_bounded_separately() {
    let nested = format!("{}abc{}", "(".repeat(65), ")".repeat(65));
    assert_eq!(regex(&nested), Err(LongPatternErrorV1::PatternAtoms));
    assert!(regex(&"a".repeat(255)).is_ok());
    assert_eq!(
        regex(&"a".repeat(256)),
        Err(LongPatternErrorV1::PatternAtoms)
    );
    assert_eq!(
        regex(&"a".repeat(1025)),
        Err(LongPatternErrorV1::PatternBytes)
    );
}
