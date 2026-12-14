//! Durable tokenized provider-state conformance for ADR-0173.

use riffdb_projection::{
    TokenizedTextConfigV1, TokenizedTextErrorV1, TokenizedTextFieldV1, TokenizedTextMutationV1,
    TokenizedTextPartitionIndexV1,
};
use riffdb_types::{
    CanonicalRecord, CommitSequence, EntityKey, EntityKeyBuilder, EntityTypeId, FieldId,
    PartitionKeyHash, ProjectionGeneration, TextAnalyzerV1, hash_entity_key,
};

fn field(value: u32) -> FieldId {
    FieldId::new(value).unwrap()
}

fn key(value: u64) -> EntityKey {
    let mut builder = EntityKeyBuilder::new(EntityTypeId::first());
    builder.push_u64(value).unwrap();
    builder.finish().unwrap()
}

fn config() -> TokenizedTextConfigV1 {
    TokenizedTextConfigV1::new(
        [7; 32],
        TextAnalyzerV1::StandardV1,
        vec![
            TokenizedTextFieldV1::new(field(1), 4).unwrap(),
            TokenizedTextFieldV1::new(field(2), 1).unwrap(),
        ],
    )
    .unwrap()
}

fn upsert(value: u64, title: &str, body: &str) -> TokenizedTextMutationV1 {
    TokenizedTextMutationV1::upsert(
        key(value),
        vec![(field(1), title.to_owned()), (field(2), body.to_owned())],
        CanonicalRecord::new(Vec::new()).unwrap(),
    )
    .unwrap()
}

fn sequence(value: u64) -> CommitSequence {
    CommitSequence::new(value).unwrap()
}

#[test]
fn segment_carries_positions_frequencies_norms_and_canonical_checkpoint() {
    let partition = PartitionKeyHash::from_bytes([3; 32]);
    let generation = ProjectionGeneration::new(9).unwrap();
    let mut index = TokenizedTextPartitionIndexV1::new(config(), partition, generation);
    index
        .apply(
            sequence(10),
            &[
                upsert(1, "Rust rust database", "durable search"),
                upsert(2, "Rust guide", "search without sidecars"),
            ],
        )
        .unwrap();

    let first = key(1);
    let first_hash = hash_entity_key(first.as_bytes());
    let title_rust = index
        .posting(field(1), "rust")
        .unwrap()
        .get(&first_hash)
        .unwrap();
    assert_eq!(title_rust.frequency(), 2);
    assert_eq!(title_rust.positions(), &[0, 1]);
    assert_eq!(index.field_length(first_hash, field(1)), Some(3));
    assert_eq!(index.document_count(), 2);

    let checkpoint = index.to_checkpoint_bytes().unwrap();
    let recovered = TokenizedTextPartitionIndexV1::from_checkpoint_bytes(&checkpoint).unwrap();
    assert_eq!(recovered, index);
    assert_eq!(recovered.to_checkpoint_bytes().unwrap(), checkpoint);

    let mut compacted = recovered.clone();
    compacted.compact().unwrap();
    assert_eq!(compacted, recovered);

    let rebuilt = TokenizedTextPartitionIndexV1::rebuild(
        config(),
        partition,
        generation,
        sequence(10),
        &[
            upsert(1, "Rust rust database", "durable search"),
            upsert(2, "Rust guide", "search without sidecars"),
        ],
    )
    .unwrap();
    assert_eq!(rebuilt, index);
}

#[test]
fn failed_epoch_is_atomic_and_update_delete_remove_old_postings() {
    let mut index = TokenizedTextPartitionIndexV1::new(
        config(),
        PartitionKeyHash::from_bytes([4; 32]),
        ProjectionGeneration::new(1).unwrap(),
    );
    index
        .apply(sequence(1), &[upsert(1, "old term", "body")])
        .unwrap();
    let before = index.clone();
    let invalid = TokenizedTextMutationV1::upsert(
        key(2),
        vec![(field(99), "not declared".to_owned())],
        CanonicalRecord::new(Vec::new()).unwrap(),
    )
    .unwrap();
    assert_eq!(
        index.apply(sequence(2), &[invalid]),
        Err(TokenizedTextErrorV1::UnknownField)
    );
    assert_eq!(index, before);

    let first_hash = hash_entity_key(key(1).as_bytes());
    index
        .apply(sequence(2), &[upsert(1, "new term", "body")])
        .unwrap();
    assert!(index.posting(field(1), "old").is_none());
    assert!(
        index
            .posting(field(1), "new")
            .unwrap()
            .contains_key(&first_hash)
    );
    index
        .apply(sequence(3), &[TokenizedTextMutationV1::delete(key(1))])
        .unwrap();
    assert_eq!(index.document_count(), 0);
    assert!(index.posting(field(1), "new").is_none());
}

#[test]
fn corrupt_mixed_and_noncanonical_checkpoints_fail_closed() {
    let mut index = TokenizedTextPartitionIndexV1::new(
        config(),
        PartitionKeyHash::from_bytes([5; 32]),
        ProjectionGeneration::new(1).unwrap(),
    );
    index
        .apply(sequence(1), &[upsert(1, "one two", "three")])
        .unwrap();
    let bytes = index.to_checkpoint_bytes().unwrap();

    let mut unknown_version = bytes.clone();
    unknown_version[5] = 2;
    assert_eq!(
        TokenizedTextPartitionIndexV1::from_checkpoint_bytes(&unknown_version),
        Err(TokenizedTextErrorV1::UnsupportedFormat)
    );

    let mut corrupt_posting = bytes.clone();
    let last = corrupt_posting.last_mut().unwrap();
    *last ^= 1;
    assert_eq!(
        TokenizedTextPartitionIndexV1::from_checkpoint_bytes(&corrupt_posting),
        Err(TokenizedTextErrorV1::InvalidCheckpoint)
    );

    let mut trailing = bytes;
    trailing.push(0);
    assert_eq!(
        TokenizedTextPartitionIndexV1::from_checkpoint_bytes(&trailing),
        Err(TokenizedTextErrorV1::InvalidCheckpoint)
    );
}

#[test]
fn incremental_epoch_maintenance_equals_full_rebuild_over_the_same_rows() {
    use std::collections::BTreeMap;

    let partition = PartitionKeyHash::from_bytes([6; 32]);
    let generation = ProjectionGeneration::new(2).unwrap();
    let mut index = TokenizedTextPartitionIndexV1::new(config(), partition, generation);
    let mut retained: BTreeMap<u64, TokenizedTextMutationV1> = BTreeMap::new();

    let epochs = [
        vec![
            (
                1_u64,
                Some(upsert(1, "rust durable engine", "alpha beta gamma")),
            ),
            (2, Some(upsert(2, "rust query planner", "beta delta"))),
            (3, Some(upsert(3, "projection watermark", "gamma epsilon"))),
        ],
        vec![
            // Overwrite doc 2 with different terms, delete doc 3, insert doc 4 sharing terms.
            (2, Some(upsert(2, "deterministic transaction", "zeta eta"))),
            (3, None),
            (4, Some(upsert(4, "rust durable engine", "alpha theta"))),
        ],
        vec![
            // Re-add doc 3, delete doc 1, overwrite doc 4.
            (3, Some(upsert(3, "projection recovery", "epsilon iota"))),
            (1, None),
            (4, Some(upsert(4, "final four title", "delta epsilon"))),
        ],
    ];

    for (step, mutations_spec) in epochs.into_iter().enumerate() {
        let seq = sequence(step as u64 + 1);
        let mut batch = Vec::with_capacity(mutations_spec.len());
        for (doc_id, change) in mutations_spec {
            match change {
                Some(mutation) => {
                    retained.insert(doc_id, mutation.clone());
                    batch.push(mutation);
                }
                None => {
                    retained.remove(&doc_id);
                    batch.push(TokenizedTextMutationV1::delete(key(doc_id)));
                }
            }
        }
        index.apply(seq, &batch).unwrap();

        let rebuild_batch: Vec<TokenizedTextMutationV1> = retained.values().cloned().collect();
        let rebuilt = TokenizedTextPartitionIndexV1::rebuild(
            config(),
            partition,
            generation,
            seq,
            &rebuild_batch,
        )
        .unwrap();
        assert_eq!(index, rebuilt, "diverged at epoch {}", seq.get());
        assert_eq!(
            index.to_checkpoint_bytes().unwrap(),
            rebuilt.to_checkpoint_bytes().unwrap(),
            "checkpoint bytes diverged at epoch {}",
            seq.get()
        );
    }
}

#[test]
// req: QRY-001, PRJ-001, PRJ-004
fn fuzzy_expansion_budget_is_shared_by_fields_and_survives_recovery() {
    let mut index = TokenizedTextPartitionIndexV1::new(
        config(),
        PartitionKeyHash::from_bytes([3; 32]),
        ProjectionGeneration::new(9).unwrap(),
    );
    let mut tokens = vec!["aaaa".to_owned()];
    for position in 0..3 {
        for letter in 'b'..='z' {
            let mut word = "aaaa".to_owned();
            word.replace_range(position..position + 1, &letter.to_string());
            tokens.push(word);
        }
    }
    tokens.sort();
    let title = tokens[..38].join(" ");
    let body = tokens[38..].join(" ");
    index
        .apply(sequence(1), &[upsert(1, &title, &body)])
        .unwrap();
    let recovered =
        TokenizedTextPartitionIndexV1::from_checkpoint_bytes(&index.to_checkpoint_bytes().unwrap())
            .unwrap();
    for provider in [&index, &recovered] {
        let hits = provider.search_bm25_fuzzy_v1("aaaa", 1, 1).unwrap();
        assert_eq!(hits[0].matched_terms(), &tokens[..64]);
    }
}

#[test]
// req: QRY-001
fn bounded_edit_distance_agrees_with_full_unicode_matrix() {
    use riffdb_projection::levenshtein_distance_bounded_v1;
    let mut words = vec![String::new()];
    for _ in 0..4 {
        words = words
            .iter()
            .flat_map(|prefix| ["", "a", "猫", "🙂"].map(|ch| format!("{prefix}{ch}")))
            .collect();
        words.sort();
        words.dedup();
    }
    for a in &words {
        for b in &words {
            let mut costs: Vec<_> = (0..=b.chars().count()).collect();
            for (i, x) in a.chars().enumerate() {
                let previous = costs.clone();
                costs[0] = i + 1;
                for (j, y) in b.chars().enumerate() {
                    costs[j + 1] = (previous[j] + usize::from(x != y))
                        .min(costs[j] + 1)
                        .min(previous[j + 1] + 1);
                }
            }
            let distance = *costs.last().unwrap() as u8;
            for d in 0..=3 {
                assert_eq!(
                    levenshtein_distance_bounded_v1(a, b, d),
                    (distance <= d && d <= 2).then_some(distance),
                    "{a:?}, {b:?}, {d}"
                );
            }
        }
    }
}

#[test]
// req: QRY-001, QRY-002, PRJ-001, PRJ-004
fn snippets_highlight_unicode_matches_with_bounded_context() {
    use riffdb_projection::{extract_pattern_snippet_v1, extract_snippet_v1};
    use riffdb_types::{CompiledLongPatternV1, LongPatternOperatorV1, LongPatternProfileV1};
    let source = format!("{} CONNECTING café 😃 {}", "🌱".repeat(80), "🙂".repeat(80));
    let snippet = extract_snippet_v1(
        &source,
        TextAnalyzerV1::EnglishStemV1,
        "connected",
        0,
        usize::MAX,
    );
    assert!(snippet.contains("<<CONNECTING>>"));
    assert!(snippet.len() <= 512 && snippet.starts_with("...") && snippet.ends_with("..."));
    let pattern = CompiledLongPatternV1::compile(
        LongPatternOperatorV1::MatchesRegex,
        LongPatternProfileV1::BinaryUtf8V1,
        "café .",
    )
    .unwrap();
    assert!(pattern.mandatory_grams().contains(b"caf"));
    let highlighted = extract_pattern_snippet_v1(&source, &pattern, usize::MAX).unwrap();
    assert!(highlighted.contains("<<café 😃>>"));
    assert!(
        highlighted.len() <= 512 && highlighted.starts_with("...") && highlighted.ends_with("...")
    );
}
