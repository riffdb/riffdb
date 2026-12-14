//! Versioned English analyzer semantics.
#![forbid(unsafe_code)]

use riffdb_types::TextAnalyzerV1;

#[test]
// req: FTS-002, PRJ-004
fn porter2_handles_consonantal_y_and_conditional_suffixes() {
    let terms: Vec<_> = TextAnalyzerV1::EnglishStemV2
        .analyze("enjoying analogies rapidly")
        .map(|term| (term.position(), term.term().to_owned()))
        .collect();
    assert_eq!(
        terms,
        [
            (0, "enjoy".to_owned()),
            (1, "analog".to_owned()),
            (2, "rapid".to_owned())
        ]
    );
}

#[test]
// req: FTS-002
fn legacy_stems_stay_frozen_when_corrected_english_is_available() {
    let stems = |version: TextAnalyzerV1, text: &str| {
        version
            .analyze(text)
            .map(|t| t.term().to_owned())
            .collect::<Vec<_>>()
    };
    let input = "Analogies rapidly vying evening added café";
    assert_eq!(
        stems(TextAnalyzerV1::EnglishStemV1, input),
        ["analogi", "rapidli", "vy", "even", "ad", "café"]
    );
    assert_eq!(
        stems(TextAnalyzerV1::EnglishStemV2, input),
        ["analog", "rapid", "vie", "evening", "add", "café"]
    );
    assert_eq!(
        stems(
            TextAnalyzerV1::EnglishStemV2,
            "skies playing crying yodeling relational conditional generously"
        ),
        ["sky", "play", "cri", "yodel", "relat", "condit", "generous"]
    );
}
