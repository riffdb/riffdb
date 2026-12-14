//! Reference semantics for exact bounded tokenized matching (ADR-0173).

use std::collections::BTreeMap;

use riffdb_projection::{TokenizedTextMutationV1, TokenizedTextPartitionIndexV1};
use riffdb_query_executor::{
    TokenizedTextExecutionErrorV1, execute_tokenized_text_v1, riff_bm25_v1_score,
};
use riffdb_query_ir::{TokenizedMatchKindV1, TokenizedRankingV1};
use riffdb_types::{CanonicalRecord, PartitionKeyHash};

#[path = "support/tokenized_fixture.rs"]
mod fixture;
use fixture::*;

#[test]
fn riff_bm25_v1_has_exact_fixed_point_scores_and_key_ties() {
    let provider = provider();
    let plan = plan_with_ranking(
        TokenizedMatchKindV1::Disjunction,
        TokenizedRankingV1::RiffBm25V1,
        16,
        16,
    );
    let terms = vec!["rust".to_owned(), "database".to_owned()];
    let scores = [1_u64, 2, 3].map(|id| {
        riff_bm25_v1_score(
            &plan,
            &provider,
            riffdb_types::hash_entity_key(key(id).as_bytes()),
            &terms,
        )
        .unwrap()
    });
    assert_eq!(scores, [3_697_476, 3_697_476, 2_640_400]);
    let page = execute_tokenized_text_v1(
        &plan,
        &provider,
        generation(),
        sequence(11),
        "rust database",
        0,
        16,
    )
    .unwrap();
    assert_eq!(
        ids(&page),
        vec![key(1).as_bytes(), key(2).as_bytes(), key(3).as_bytes()]
    );
}

fn ids(page: &riffdb_query_executor::TokenizedTextResultPageV1) -> Vec<Vec<u8>> {
    page.rows()
        .iter()
        .map(|row| row.key().as_bytes().to_vec())
        .collect()
}

#[test]
fn four_closed_shapes_match_exact_reference_semantics() {
    let provider = provider();
    let conjunction = execute_tokenized_text_v1(
        &plan(TokenizedMatchKindV1::Conjunction, 16, 16),
        &provider,
        generation(),
        sequence(11),
        "rust database",
        0,
        16,
    )
    .unwrap();
    assert_eq!(
        ids(&conjunction),
        vec![key(1).as_bytes(), key(2).as_bytes(), key(3).as_bytes()]
    );

    let disjunction = execute_tokenized_text_v1(
        &plan(TokenizedMatchKindV1::Disjunction, 16, 16),
        &provider,
        generation(),
        sequence(11),
        "rust exact",
        0,
        16,
    )
    .unwrap();
    assert_eq!(
        ids(&disjunction),
        vec![key(1).as_bytes(), key(2).as_bytes(), key(3).as_bytes()]
    );

    let phrase = execute_tokenized_text_v1(
        &plan(TokenizedMatchKindV1::Phrase, 16, 16),
        &provider,
        generation(),
        sequence(11),
        "rust durable",
        0,
        16,
    )
    .unwrap();
    assert_eq!(ids(&phrase), vec![key(1).as_bytes()]);

    let proximity = execute_tokenized_text_v1(
        &plan(TokenizedMatchKindV1::Proximity(2), 16, 16),
        &provider,
        generation(),
        sequence(11),
        "rust database",
        0,
        16,
    )
    .unwrap();
    assert_eq!(ids(&proximity), vec![key(1).as_bytes()]);
}

#[test]
fn budgets_and_epoch_mismatch_refuse_without_partial_rows() {
    let provider = provider();
    assert_eq!(
        execute_tokenized_text_v1(
            &plan(TokenizedMatchKindV1::Disjunction, 1, 1),
            &provider,
            generation(),
            sequence(11),
            "rust exact",
            0,
            1,
        ),
        Err(TokenizedTextExecutionErrorV1::CandidateLimit)
    );
    assert_eq!(
        execute_tokenized_text_v1(
            &plan(TokenizedMatchKindV1::Conjunction, 16, 16),
            &provider,
            generation(),
            sequence(12),
            "rust",
            0,
            1,
        ),
        Err(TokenizedTextExecutionErrorV1::EpochMismatch)
    );
}

#[test]
fn randomized_history_matches_reference_across_recovery_and_compaction() {
    let mut provider = TokenizedTextPartitionIndexV1::new(
        config(),
        PartitionKeyHash::from_bytes([8; 32]),
        generation(),
    );
    let mut reference = BTreeMap::<u64, (String, String)>::new();
    let vocabulary = ["rust", "database", "search", "durable", "exact", "guide"];
    let mut random = 0x51_7c_a9_d3_u64;

    for epoch in 1..=96_u64 {
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let id = random % 16 + 1;
        let mutation = if random.is_multiple_of(7) {
            reference.remove(&id);
            TokenizedTextMutationV1::delete(key(id))
        } else {
            let first = vocabulary[(random as usize >> 8) % vocabulary.len()];
            let second = vocabulary[(random as usize >> 16) % vocabulary.len()];
            let third = vocabulary[(random as usize >> 24) % vocabulary.len()];
            let title = format!("{first} {second}");
            let body = format!("{third} {first}");
            reference.insert(id, (title.clone(), body.clone()));
            TokenizedTextMutationV1::upsert(
                key(id),
                vec![(field(1), title), (field(2), body)],
                CanonicalRecord::new(Vec::new()).unwrap(),
            )
            .unwrap()
        };
        provider.apply(sequence(epoch), &[mutation]).unwrap();
        if epoch % 7 == 0 {
            provider.compact().unwrap();
        }
        if epoch % 11 == 0 {
            provider = TokenizedTextPartitionIndexV1::from_checkpoint_bytes(
                &provider.to_checkpoint_bytes().unwrap(),
            )
            .unwrap();
        }

        for kind in [
            TokenizedMatchKindV1::Conjunction,
            TokenizedMatchKindV1::Disjunction,
        ] {
            let page = execute_tokenized_text_v1(
                &plan(kind, 64, 64),
                &provider,
                generation(),
                sequence(epoch),
                "rust search",
                0,
                64,
            )
            .unwrap();
            let mut expected = reference
                .iter()
                .filter_map(|(id, (title, body))| {
                    let combined = format!("{title} {body}");
                    let rust = combined.split_whitespace().any(|term| term == "rust");
                    let search = combined.split_whitespace().any(|term| term == "search");
                    let matches = match kind {
                        TokenizedMatchKindV1::Conjunction => rust && search,
                        TokenizedMatchKindV1::Disjunction => rust || search,
                        TokenizedMatchKindV1::Phrase
                        | TokenizedMatchKindV1::Proximity(_)
                        | TokenizedMatchKindV1::Fuzzy(_) => false,
                    };
                    matches.then(|| key(*id).as_bytes().to_vec())
                })
                .collect::<Vec<_>>();
            expected.sort_unstable();
            assert_eq!(ids(&page), expected, "epoch {epoch}, kind {kind:?}");
            assert_eq!(page.exact_total() as usize, expected.len());
        }
    }
}

// req: OQ-019
#[test]
fn review_proximity_retains_all_reachable_intermediate_positions() {
    let mut provider = provider();
    // a@0, b@1, b@4, c@8: only the later b completes distance-four proximity.
    provider
        .apply(
            sequence(12),
            &[TokenizedTextMutationV1::upsert(
                key(1),
                vec![
                    (field(1), "a b x x b x x x c".into()),
                    (field(2), "".into()),
                ],
                CanonicalRecord::new(Vec::new()).unwrap(),
            )
            .unwrap()],
        )
        .unwrap();
    let plan = plan(TokenizedMatchKindV1::Proximity(4), 10, 10);
    let page =
        execute_tokenized_text_v1(&plan, &provider, generation(), sequence(12), "a b c", 0, 10)
            .unwrap();
    assert_eq!(page.rows().len(), 1);
    assert_eq!(page.rows()[0].key(), &key(1));
}

#[test]
fn fuzzy_bm25_snippets_and_hybrid_rrf_execute_through_compiled_plan() {
    use riffdb_query_executor::execute_tokenized_text_with_vector_v1;
    use riffdb_types::{CanonicalVector, FieldId};

    let vec_field = FieldId::new(3).unwrap();
    let desc = riffdb_types::ProjectionProviderDescriptorV1::new(
        riffdb_types::ProjectionProviderKindV1::TokenizedText,
        riffdb_types::ProjectionProviderPostureV1::Exact,
        riffdb_types::ProjectionProviderCapabilitiesV1::CANDIDATE
            | riffdb_types::ProjectionProviderCapabilitiesV1::FILTER
            | riffdb_types::ProjectionProviderCapabilitiesV1::ORDER
            | riffdb_types::ProjectionProviderCapabilitiesV1::WINDOW
            | riffdb_types::ProjectionProviderCapabilitiesV1::OUTPUT,
        riffdb_types::ProjectionProviderPolicyModeV1::PartitionAligned,
        riffdb_types::ProjectionProviderStaticBoundsV1 {
            max_candidates: 64,
            max_output_rows: 64,
            max_measures: 0,
            max_input_bytes: 1_024,
            max_work_units: 1_024,
            max_state_bytes_per_row: 65_536,
            max_diagnostic_bytes: 1_024,
            retained_epochs: 4,
            max_catchup_lag: 16,
            max_epoch_lease_steps: 64,
        },
        riffdb_types::ProjectionProviderStateIdentityV1::new(
            std::num::NonZeroU32::new(1).unwrap(),
            riffdb_types::TOKENIZED_TEXT_PROVIDER_STATE_SCHEMA_HASH_V1,
        ),
    )
    .unwrap();
    let hybrid_plan = riffdb_query_ir::TokenizedTextPlanV1::new(
        riffdb_types::EntityTypeId::first(),
        riffdb_types::IndexId::first(),
        [7; 32],
        riffdb_types::TextAnalyzerV1::EnglishStemV1,
        vec![
            riffdb_query_ir::TokenizedTextPlanFieldV1::new(FieldId::new(1).unwrap(), 4).unwrap(),
            riffdb_query_ir::TokenizedTextPlanFieldV1::new(FieldId::new(2).unwrap(), 1).unwrap(),
        ],
        TokenizedMatchKindV1::Fuzzy(1),
        TokenizedRankingV1::HybridRrfV1 {
            vector_field: vec_field,
            vector_metric: riffdb_types::DistanceMetric::Euclidean,
            snippets: true,
        },
        8,
        64,
        64,
        desc,
        riffdb_riffql_syntax::Span { start: 0, end: 10 },
    )
    .unwrap();

    let cfg = riffdb_projection::TokenizedTextConfigV1::new(
        [7; 32],
        riffdb_types::TextAnalyzerV1::EnglishStemV1,
        vec![
            riffdb_projection::TokenizedTextFieldV1::new(FieldId::new(1).unwrap(), 4).unwrap(),
            riffdb_projection::TokenizedTextFieldV1::new(FieldId::new(2).unwrap(), 1).unwrap(),
        ],
    )
    .unwrap();
    let mut prov = riffdb_projection::TokenizedTextPartitionIndexV1::new(
        cfg,
        riffdb_types::PartitionKeyHash::from_bytes([9; 32]),
        generation(),
    );

    let make_row = |id: u64, title: &str, body: &str, v: [f32; 4]| {
        let out = CanonicalRecord::new(vec![
            (
                FieldId::new(1).unwrap(),
                riffdb_types::CanonicalValue::string(title).unwrap(),
            ),
            (
                FieldId::new(2).unwrap(),
                riffdb_types::CanonicalValue::string(body).unwrap(),
            ),
            (
                vec_field,
                riffdb_types::CanonicalValue::Vector(CanonicalVector::new(v.to_vec()).unwrap()),
            ),
        ])
        .unwrap();
        TokenizedTextMutationV1::upsert(
            key(id),
            vec![(field(1), title.to_owned()), (field(2), body.to_owned())],
            out,
        )
        .unwrap()
    };
    prov.apply(
        sequence(1),
        &[
            make_row(
                1,
                "distributed postgres storage",
                "consensus replication guide",
                [0.9, 0.1, 0.0, 0.0],
            ),
            make_row(
                2,
                "postgres query optimizer",
                "postgres indexing internals",
                [0.1, 0.9, 0.0, 0.0],
            ),
        ],
    )
    .unwrap();

    // Typo query "postgre" (edit distance 1 from "postgres") + vector closest to doc 1
    let page = execute_tokenized_text_with_vector_v1(
        &hybrid_plan,
        &prov,
        generation(),
        sequence(1),
        "postgre",
        Some(&[1.0, 0.0, 0.0, 0.0]),
        0,
        10,
    )
    .unwrap();
    assert_eq!(page.exact_total(), 2);
    let top_fields = page.rows()[0].output().fields();
    let riffdb_types::CanonicalValue::String(snippet_title) = &top_fields[0].1 else {
        panic!("expected string title");
    };
    assert!(
        snippet_title.as_str().contains("<<postgres>>"),
        "expected highlighted snippet in title, got: {}",
        snippet_title.as_str()
    );
}

#[test]
// req: VEC-006, VEC-010
fn hybrid_rrf_respects_declared_vector_metric_and_fuzzy_uses_adr0339_attenuation() {
    use riffdb_projection::TokenizedTextMutationV1;
    use riffdb_query_executor::execute_tokenized_text_with_vector_v1;
    use riffdb_types::{CanonicalVector, FieldId};

    let vec_field = FieldId::new(3).unwrap();
    let cfg = riffdb_projection::TokenizedTextConfigV1::new(
        [7; 32],
        riffdb_types::TextAnalyzerV1::EnglishStemV1,
        vec![
            riffdb_projection::TokenizedTextFieldV1::new(field(1), 4).unwrap(),
            riffdb_projection::TokenizedTextFieldV1::new(field(2), 1).unwrap(),
        ],
    )
    .unwrap();
    let mut prov = riffdb_projection::TokenizedTextPartitionIndexV1::new(
        cfg,
        riffdb_types::PartitionKeyHash::from_bytes([9; 32]),
        generation(),
    );
    let make_row = |id: u64, title: &str, body: &str, v: [f32; 4]| {
        let out = CanonicalRecord::new(vec![
            (
                field(1),
                riffdb_types::CanonicalValue::string(title).unwrap(),
            ),
            (
                field(2),
                riffdb_types::CanonicalValue::string(body).unwrap(),
            ),
            (
                vec_field,
                riffdb_types::CanonicalValue::Vector(CanonicalVector::new(v.to_vec()).unwrap()),
            ),
        ])
        .unwrap();
        TokenizedTextMutationV1::upsert(
            key(id),
            vec![(field(1), title.to_owned()), (field(2), body.to_owned())],
            out,
        )
        .unwrap()
    };

    // Query = [1, 0, 0, 0]
    // Doc 1: "alpha" (1x), vec [1.05, 0.2, 0, 0] -> best Euclidean (0.206), DotProduct = 1.05, Cosine > 0
    // Doc 2: "alpha" (1x), vec [5.0, 0.0, 0, 0]  -> worst Euclidean (4.0), best DotProduct = 5.0, best Cosine = 0.0
    // Doc 3: "alpha alpha alpha" (3x, BM25 rank 0), vec [0.0, 1.0, 0, 0] -> orthogonal (worst Dot/Cos, mid Euclid)
    // Wait: give Doc 1 BM25 rank 2 (shortest/least), Doc 2 BM25 rank 1, Doc 3 BM25 rank 0? Even simpler:
    // Give Doc 1 and Doc 2 identical BM25 (both have "alpha"), and give Doc 2 key(2) vs Doc 1 key(1),
    // PLUS Doc 3 with "alpha beta" (lower BM25 due to length):
    // Actually give Doc 1 slightly LESS BM25 than Doc 2? Wait:
    // If Doc 1 has BM25 rank 1 (title="alpha", body="x y z") and Doc 2 has BM25 rank 0 (title="alpha alpha", body="x"):
    // - Under Euclidean: Doc 1 is vec rank 0 (score 1/61 + 1/62), Doc 2 is vec rank 1 (score 1/62 + 1/61) -> TIE -> key(1) wins!
    // - Under DotProduct & Cosine: Doc 2 is vec rank 0 AND BM25 rank 0 (score 2/61) -> Doc 2 STRICTLY wins!
    // Even stronger (no tie at all): 3 docs!
    // Doc 1: BM25 rank 0 ("alpha alpha alpha"), vec [0.0, 10.0, 0, 0] (worst Euclid, worst Dot, worst Cos) -> wait
    // Doc 1: BM25 rank 1 ("alpha"), vec [1.05, 0.1, 0, 0] (Euclid rank 0 -> 1/61+1/62; Dot/Cos rank 1 -> 1/62+1/62)
    // Doc 2: BM25 rank 1? No, BM25 rank 2 ("alpha filler filler filler"), vec [5.0, 0.0, 0, 0] (Euclid rank 2; Dot/Cos rank 0)
    // Let's compare Doc 1 (key 1) vs Doc 2 (key 2) with Doc 1 having vec [5.0, 0, 0, 0] and Doc 2 having vec [1.05, 0.1, 0, 0],
    // both with identical text ("alpha") so Doc 1 has BM25 rank 0 and Doc 2 has BM25 rank 1:
    // - Under DotProduct / Cosine: Doc 1 gets (bm25=0, vec=0) -> wins!
    // - Under Euclidean: Doc 2 gets (bm25=1, vec=0), Doc 1 gets (bm25=0, vec=1) -> swap roles with key 1 = [1.05, 0.1] and key 2 = [5.0, 0.0] and give key 2 higher BM25 ("alpha alpha"):
    //   Wait: if key 1 has ("alpha alpha", [1.05, 0.1]) (BM25=0, Euclid=0 -> 2/61, Dot/Cos=1 -> 1/61+1/62)
    //   and key 2 has ("alpha", [5.0, 0.0]) -> better: key 1 has ("alpha filler filler", [1.05, 0.1]) (BM25=1),
    //   key 2 has ("alpha", [5.0, 0.0]) (BM25=0) ->
    //   Under Euclidean: key 1 = (bm25=1, vec=0), key 2 = (bm25=0, vec=1) -> TIE, key(1) comes FIRST!
    //   Under DotProduct & Cosine: key 2 = (bm25=0, vec=0) -> STRICTLY beats key 1 (bm25=1, vec=1), so key(2) comes FIRST!
    prov.apply(
        sequence(1),
        &[
            make_row(1, "alpha filler filler", "filler", [1.05, 0.1, 0.0, 0.0]),
            make_row(2, "alpha", "", [5.0, 0.0, 0.0, 0.0]),
        ],
    )
    .unwrap();

    let build_desc = || {
        riffdb_types::ProjectionProviderDescriptorV1::new(
            riffdb_types::ProjectionProviderKindV1::TokenizedText,
            riffdb_types::ProjectionProviderPostureV1::Exact,
            riffdb_types::ProjectionProviderCapabilitiesV1::CANDIDATE
                | riffdb_types::ProjectionProviderCapabilitiesV1::FILTER
                | riffdb_types::ProjectionProviderCapabilitiesV1::ORDER
                | riffdb_types::ProjectionProviderCapabilitiesV1::WINDOW
                | riffdb_types::ProjectionProviderCapabilitiesV1::OUTPUT,
            riffdb_types::ProjectionProviderPolicyModeV1::PartitionAligned,
            riffdb_types::ProjectionProviderStaticBoundsV1 {
                max_candidates: 64,
                max_output_rows: 64,
                max_measures: 0,
                max_input_bytes: 1_024,
                max_work_units: 1_024,
                max_state_bytes_per_row: 65_536,
                max_diagnostic_bytes: 1_024,
                retained_epochs: 4,
                max_catchup_lag: 16,
                max_epoch_lease_steps: 64,
            },
            riffdb_types::ProjectionProviderStateIdentityV1::new(
                std::num::NonZeroU32::new(1).unwrap(),
                riffdb_types::TOKENIZED_TEXT_PROVIDER_STATE_SCHEMA_HASH_V1,
            ),
        )
        .unwrap()
    };

    let build_plan = |metric: riffdb_types::DistanceMetric| {
        riffdb_query_ir::TokenizedTextPlanV1::new(
            riffdb_types::EntityTypeId::first(),
            riffdb_types::IndexId::first(),
            [7; 32],
            riffdb_types::TextAnalyzerV1::EnglishStemV1,
            vec![
                riffdb_query_ir::TokenizedTextPlanFieldV1::new(field(1), 4).unwrap(),
                riffdb_query_ir::TokenizedTextPlanFieldV1::new(field(2), 1).unwrap(),
            ],
            TokenizedMatchKindV1::Conjunction,
            TokenizedRankingV1::HybridRrfV1 {
                vector_field: vec_field,
                vector_metric: metric,
                snippets: false,
            },
            8,
            64,
            64,
            build_desc(),
            riffdb_riffql_syntax::Span { start: 0, end: 10 },
        )
        .unwrap()
    };

    let q = [1.0_f32, 0.0, 0.0, 0.0];
    let euclid_page = execute_tokenized_text_with_vector_v1(
        &build_plan(riffdb_types::DistanceMetric::Euclidean),
        &prov,
        generation(),
        sequence(1),
        "alpha",
        Some(&q),
        0,
        10,
    )
    .unwrap();
    let dot_plan = build_plan(riffdb_types::DistanceMetric::DotProduct);
    let dot_page_0 = execute_tokenized_text_with_vector_v1(
        &dot_plan,
        &prov,
        generation(),
        sequence(1),
        "alpha",
        Some(&q),
        0,
        1,
    )
    .unwrap();
    let dot_page_1 = execute_tokenized_text_with_vector_v1(
        &dot_plan,
        &prov,
        generation(),
        sequence(1),
        "alpha",
        Some(&q),
        1,
        1,
    )
    .unwrap();
    let cos_page = execute_tokenized_text_with_vector_v1(
        &build_plan(riffdb_types::DistanceMetric::Cosine),
        &prov,
        generation(),
        sequence(1),
        "alpha",
        Some(&q),
        0,
        10,
    )
    .unwrap();

    assert_eq!(euclid_page.rows()[0].key(), &key(1));
    assert_eq!(euclid_page.rows()[1].key(), &key(2));
    assert_eq!(
        dot_page_0.rows()[0].key(),
        &key(2),
        "DotProduct must rank doc 2 first"
    );
    assert_eq!(
        dot_page_1.rows()[0].key(),
        &key(1),
        "DotProduct page 2 must return doc 1 cleanly"
    );
    assert_eq!(
        cos_page.rows()[0].key(),
        &key(2),
        "Cosine must rank doc 2 first"
    );
    assert_ne!(
        build_plan(riffdb_types::DistanceMetric::Euclidean).to_canonical_bytes(),
        build_plan(riffdb_types::DistanceMetric::DotProduct).to_canonical_bytes()
    );

    // With equal text, BM25 order is key order. Ranks (3,21) and
    // (14,8) both score 28,218 before equal weights at micro precision.
    // Dividing at nanounit precision incorrectly puts key 14 first.
    let mut ranks = (1..=21).collect::<Vec<_>>();
    ranks.swap(2, 20);
    ranks.swap(13, 7);
    let rows = ranks
        .into_iter()
        .enumerate()
        .map(|(i, rank)| make_row((i + 1) as u64, "alpha", "", [rank as f32 + 1., 0., 0., 0.]))
        .collect::<Vec<_>>();
    prov.apply(sequence(2), &rows).unwrap();
    let tied = execute_tokenized_text_with_vector_v1(
        &build_plan(riffdb_types::DistanceMetric::Euclidean),
        &prov,
        generation(),
        sequence(2),
        "alpha",
        Some(&q),
        0,
        21,
    )
    .unwrap();
    let position = |id| {
        tied.rows()
            .iter()
            .position(|row| row.key() == &key(id))
            .unwrap()
    };
    assert!(
        position(3) < position(14),
        "micro-unit ties must use canonical key order"
    );

    // D-03: Verify exact ADR-0339 fuzzy attenuation (100% / 75% / 50%).
    // Doc 1 has 1 term at edit distance 1 ("abcdeg", weight = 75%).
    // Doc 2 has 2 distinct terms at edit distance 2 ("abcdfg", "abcefg", weight = 50% + 50% = 100%).
    // Under old buggy 2/3 & 1/3 decay, Doc 1 tied Doc 2 (2/3 == 2/3) and won by key(1) < key(2).
    // Under ADR-0339 (75% & 50%), Doc 2 strictly beats Doc 1!
    let mut fuzzy_prov = riffdb_projection::TokenizedTextPartitionIndexV1::new(
        riffdb_projection::TokenizedTextConfigV1::new(
            [8; 32],
            riffdb_types::TextAnalyzerV1::EnglishStemV1,
            vec![
                riffdb_projection::TokenizedTextFieldV1::new(field(1), 1).unwrap(),
                riffdb_projection::TokenizedTextFieldV1::new(field(2), 1).unwrap(),
            ],
        )
        .unwrap(),
        riffdb_types::PartitionKeyHash::from_bytes([9; 32]),
        generation(),
    );
    fuzzy_prov
        .apply(
            sequence(1),
            &[
                make_row(1, "abcdeg zzzzzz", "", [0.0; 4]),
                make_row(2, "abcdfg abcefg", "", [0.0; 4]),
            ],
        )
        .unwrap();
    let fuzzy_plan = riffdb_query_ir::TokenizedTextPlanV1::new(
        riffdb_types::EntityTypeId::first(),
        riffdb_types::IndexId::first(),
        [8; 32],
        riffdb_types::TextAnalyzerV1::EnglishStemV1,
        vec![
            riffdb_query_ir::TokenizedTextPlanFieldV1::new(field(1), 1).unwrap(),
            riffdb_query_ir::TokenizedTextPlanFieldV1::new(field(2), 1).unwrap(),
        ],
        TokenizedMatchKindV1::Fuzzy(2),
        TokenizedRankingV1::RiffBm25V1,
        8,
        64,
        64,
        build_desc(),
        riffdb_riffql_syntax::Span { start: 0, end: 10 },
    )
    .unwrap();
    let fuzzy_page = execute_tokenized_text_with_vector_v1(
        &fuzzy_plan,
        &fuzzy_prov,
        generation(),
        sequence(1),
        "abcdef",
        None,
        0,
        10,
    )
    .unwrap();
    assert_eq!(fuzzy_page.exact_total(), 2);
    assert_eq!(
        fuzzy_page.rows()[0].key(),
        &key(2),
        "ADR-0339 50% + 50% = 100% must strictly outrank single 75% distance-1 match"
    );
    assert_eq!(fuzzy_page.rows()[1].key(), &key(1));
}

#[test]
// req: QRY-001, PRJ-001, PRJ-004
fn fuzzy_query_spends_one_dictionary_budget_across_all_fields() {
    let mut index = TokenizedTextPartitionIndexV1::new(
        config(),
        PartitionKeyHash::from_bytes([3; 32]),
        generation(),
    );
    let mut words = vec!["aaaa".to_owned()];
    for position in 0..3 {
        for letter in 'b'..='z' {
            let mut word = "aaaa".to_owned();
            word.replace_range(position..position + 1, &letter.to_string());
            words.push(word);
        }
    }
    words.sort();
    let rows = words
        .iter()
        .enumerate()
        .map(|(i, word)| {
            let (title, body) = if i % 2 == 0 {
                (word.as_str(), "")
            } else {
                ("", word.as_str())
            };
            TokenizedTextMutationV1::upsert(
                key(i as u64 + 1),
                vec![(field(1), title.to_owned()), (field(2), body.to_owned())],
                CanonicalRecord::new(vec![]).unwrap(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    index.apply(sequence(1), &rows).unwrap();
    let ranked = plan_with_ranking(
        TokenizedMatchKindV1::Fuzzy(1),
        TokenizedRankingV1::RiffBm25V1,
        80,
        80,
    );
    let page = execute_tokenized_text_v1(&ranked, &index, generation(), sequence(1), "aaaa", 0, 80)
        .unwrap();
    let mut keys = ids(&page);
    keys.sort();
    assert_eq!(
        keys,
        (1..=64)
            .map(|i| key(i).as_bytes().to_vec())
            .collect::<Vec<_>>()
    );
}

#[test]
// req: FTS-002, FTS-004, QRY-001, PRJ-004
fn recovered_english_postings_cannot_be_served_by_the_other_analyzer() {
    use riffdb_types::TextAnalyzerV1::{EnglishStemV1, EnglishStemV2};
    let base = plan(TokenizedMatchKindV1::Conjunction, 8, 8);
    let make_plan = |analyzer| {
        riffdb_query_ir::TokenizedTextPlanV1::new(
            base.entity(),
            base.index(),
            base.index_identity(),
            analyzer,
            base.fields().to_vec(),
            base.kind(),
            base.ranking(),
            base.max_terms(),
            base.max_candidates(),
            base.max_results(),
            base.descriptor().clone(),
            base.span(),
        )
        .unwrap()
    };
    for (stored, other) in [
        (EnglishStemV1, EnglishStemV2),
        (EnglishStemV2, EnglishStemV1),
    ] {
        // Deliberately keep the synthetic index digest equal. The analyzer
        // itself must still match on recovery.
        let cfg = riffdb_projection::TokenizedTextConfigV1::new(
            base.index_identity(),
            stored,
            config().fields().to_vec(),
        )
        .unwrap();
        let mut index = TokenizedTextPartitionIndexV1::new(
            cfg,
            PartitionKeyHash::from_bytes([3; 32]),
            generation(),
        );
        let row = TokenizedTextMutationV1::upsert(
            key(1),
            vec![(field(1), "rapidly".to_owned()), (field(2), String::new())],
            CanonicalRecord::new(Vec::new()).unwrap(),
        )
        .unwrap();
        index.apply(sequence(1), &[row]).unwrap();
        let checkpoint = index.to_checkpoint_bytes().unwrap();
        let recovered = TokenizedTextPartitionIndexV1::from_checkpoint_bytes(&checkpoint).unwrap();
        assert_eq!(recovered.to_checkpoint_bytes().unwrap(), checkpoint);
        let search = |analyzer| {
            execute_tokenized_text_v1(
                &make_plan(analyzer),
                &recovered,
                generation(),
                sequence(1),
                "rapid",
                0,
                8,
            )
        };
        assert_eq!(
            search(other),
            Err(TokenizedTextExecutionErrorV1::PlanMismatch)
        );
        assert_eq!(
            search(stored).unwrap().rows().len(),
            usize::from(stored == EnglishStemV2)
        );
    }
}
