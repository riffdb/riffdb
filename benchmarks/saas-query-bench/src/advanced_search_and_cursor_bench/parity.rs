//! Ordered answers for the fixed, bounded benchmark corpus.
use super::{AdvancedSearchWorkloadKind as Kind, ApplicationValue, CanonicalValue, embedding};

#[derive(Debug, Eq, PartialEq, Clone)]
pub(super) enum Answer {
    Task(u64, i64, String),
    Hit(u64, String, Option<String>),
    Log(u64, String),
    Project(u64, String, String, String),
    Span(String, i64, String),
    Run(String, String, i64, String),
}

pub(super) fn canonical_text(value: Option<&CanonicalValue>) -> Result<String, String> {
    match value {
        Some(CanonicalValue::String(v)) => Ok(v.as_str().to_owned()),
        _ => Err("missing string".into()),
    }
}
pub(super) fn canonical_u64(value: Option<&CanonicalValue>) -> Result<u64, String> {
    match value {
        Some(CanonicalValue::U64(v)) => Ok(*v),
        _ => Err("missing identifier".into()),
    }
}
pub(super) fn app_text(value: Option<&ApplicationValue>) -> Result<String, String> {
    match value {
        Some(ApplicationValue::String(v)) => Ok(v.clone()),
        _ => Err("missing public string".into()),
    }
}
pub(super) fn app_u64(value: Option<&ApplicationValue>) -> Result<u64, String> {
    match value {
        Some(ApplicationValue::U64(v)) => Ok(*v),
        _ => Err("missing public identifier".into()),
    }
}

fn distance(id: u64) -> f64 {
    embedding(id)
        .components()
        .iter()
        .zip(embedding(1).components())
        .map(|(&x, &y)| (f64::from(x) - f64::from(y)).powi(2))
        .sum()
}
fn project(id: u64) -> String {
    format!("proj-{:02}", 1 + (id - 1) % 8)
}

// The reference is independent of the compiled analyzer, provider, SQL and
// seeded rows. All 128 documents have four tokens, each term occurs once,
// so the normalized BM25 TF factor is exactly one. The stem "connect" is
// one edit from "conect", while "failed" stems to the exact query "fail".
fn bm25(id: u64) -> u64 {
    let idf = |df: u64| 1_000_000 * (129 - df) / (df + 1);
    10 * idf(16) * 7500 / 10000 + if id <= 8 { 10 * idf(8) } else { 0 }
}
fn text_scores(hybrid: bool) -> Vec<(u64, u64)> {
    let mut text: Vec<_> = (1..=16).collect();
    text.sort_by_key(|&id| (std::cmp::Reverse(bm25(id)), id));
    if !hybrid {
        return text.into_iter().map(|id| (id, bm25(id))).collect();
    }
    let mut vectors = text.clone();
    vectors.sort_by(|&a, &b| distance(a).total_cmp(&distance(b)).then(a.cmp(&b)));
    let leg = |i: usize| 5000 * (1_000_000 / (61 + i as u64));
    let mut fused: Vec<_> = text
        .iter()
        .enumerate()
        .map(|(i, &id)| {
            (
                id,
                leg(i) + leg(vectors.iter().position(|&v| v == id).unwrap()),
            )
        })
        .collect();
    fused.sort_by_key(|&(id, score)| (std::cmp::Reverse(score), id));
    fused
}

// SQL exposes the rank score as well as the user-visible hit. RiffQL
// exposes the ordered hits and snippets but no numeric score column.
pub(super) fn verify_scores(
    hybrid: bool,
    rows: &[postgres::Row],
    index: usize,
) -> Result<(), String> {
    let expected = text_scores(hybrid);
    for (row, (id, score)) in rows.iter().zip(expected) {
        if row.try_get::<_, i64>(0).ok() != Some(id as i64)
            || row.try_get::<_, i64>(index).ok() != Some(score as i64)
        {
            return Err("PostgreSQL ranking score mismatch".into());
        }
    }
    Ok(())
}

pub(super) fn reference(kind: Kind) -> Vec<Answer> {
    match kind {
        Kind::MultiPageCursorScan => (1..=128)
            .map(|i| Answer::Task(i, i as i64, project(i)))
            .collect(),
        Kind::StemmedFuzzyBm25WithSnippets | Kind::HybridVectorBm25Rrf => {
            let hybrid = kind == Kind::HybridVectorBm25Rrf;
            text_scores(hybrid)
                .into_iter()
                .take(10)
                .map(|(i, _)| {
                    Answer::Hit(
                        i,
                        if i <= 8 {
                            format!("Café <<connections>> <<failed>> {i:03}")
                        } else {
                            format!("Café <<connected>> worker {i:03}")
                        },
                        hybrid.then(|| project(i)),
                    )
                })
                .collect()
        }
        Kind::TrigramRegexWithSnippets => (1..=6)
            .map(|i| Answer::Log(i, format!("<<error [conn-40{i:02}] leader lease timeout>>")))
            .collect(),
        Kind::HnswVectorMultiSourceJoin => {
            let mut all: Vec<_> = (1..=128).collect();
            all.sort_by(|&a, &b| distance(a).total_cmp(&distance(b)).then(a.cmp(&b)));
            all.into_iter()
                .take(10)
                .map(|id| {
                    Answer::Project(
                        id,
                        project(id),
                        project(id),
                        if id % 2 == 0 { "enterprise" } else { "growth" }.into(),
                    )
                })
                .collect()
        }
        Kind::RuntimeByteBudgetedWidePage => (1..=16)
            .map(|i| {
                let id = format!("span-{i:04}");
                let prompt = if i <= 2 {
                    "x".repeat(32000)
                } else {
                    "y".repeat(2000)
                };
                let body = format!(r#"{{"span_id":"{id}","prompt":"{prompt}"}}"#);
                Answer::Span(id, i * 1_000_000, body)
            })
            .collect(),
        Kind::ComposableEavJoinedOrderNullsLast => [6, 5, 4, 3, 2, 1, 8, 7]
            .into_iter()
            .map(|i| {
                let id = format!("run-{i:04}");
                let body = format!(r#"{{"run_id":"{id}","summary":"{}"}}"#, "z".repeat(512));
                Answer::Run(id, "FINISHED".into(), i * 1000, body)
            })
            .collect(),
    }
}

pub(super) fn verify(kind: Kind, engine: &str, actual: &[Answer]) -> Result<(), String> {
    let expected = reference(kind);
    if actual.len() != expected.len() || actual.is_empty() {
        return Err(format!(
            "{} {engine} count mismatch: {} vs {}",
            kind.as_str(),
            actual.len(),
            expected.len()
        ));
    }
    if let Some(at) = actual.iter().zip(&expected).position(|(a, b)| a != b) {
        return Err(format!(
            "{} {engine} ordered result mismatch at rank {}",
            kind.as_str(),
            at + 1
        ));
    }
    Ok(())
}

#[test]
// req: QRY-001, QRY-002, PRJ-001, VEC-006, VEC-010
fn rejects_equal_count_substitutions_reordering_and_corrupt_snippets_or_joins() {
    for kind in Kind::ALL {
        let mut rows = reference(kind);
        assert!(verify(kind, "test", &rows).is_ok());
        rows.swap(0, 1);
        assert!(verify(kind, "test", &rows).is_err());
        rows[1] = rows[0].clone();
        assert!(verify(kind, "test", &rows).is_err());
        rows.pop();
        assert!(verify(kind, "test", &rows).is_err());
    }
    for kind in [
        Kind::TrigramRegexWithSnippets,
        Kind::StemmedFuzzyBm25WithSnippets,
        Kind::HybridVectorBm25Rrf,
        Kind::HnswVectorMultiSourceJoin,
    ] {
        let mut rows = reference(kind);
        match &mut rows[0] {
            Answer::Log(_, s) | Answer::Hit(_, s, _) | Answer::Project(_, _, s, _) => {
                *s = "sensitive".into()
            }
            _ => unreachable!(),
        }
        assert!(
            !verify(kind, "test", &rows)
                .unwrap_err()
                .contains("sensitive")
        );
    }
}
