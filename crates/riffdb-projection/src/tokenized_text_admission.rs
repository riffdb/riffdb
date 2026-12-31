//! Admission before tokenized analyzer and posting construction.
// req: OQ-040
use super::{
    AnalyzedFieldV1, DocumentV1, MAX_TOKENIZED_DOCUMENTS_V1, TokenizedPostingV1,
    TokenizedTextConfigV1, TokenizedTextErrorV1, TokenizedTextMutationV1,
    TokenizedTextPartitionIndexV1, add_document_to_field_totals, add_document_to_postings,
    analyze_fields, hash_entity_key,
};
use riffdb_types::exact_provider_budget_v1::{
    BudgetUnavailable, ProviderAllocation, ProviderAllocationOwner, ProviderBudget,
};
use riffdb_types::{
    CommitSequence, EntityKeyHash, FieldId, OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1,
    OwnedCapacityInspectionErrorV1, OwnedCapacityInspectionV1, PartitionKeyHash,
    ProjectionGeneration, TextAnalyzerV1, UNICODE_FOLD_V1_MAXIMUM_EXPANSION,
};
use std::collections::{BTreeMap, BTreeSet};
use std::mem::{align_of, size_of};

#[doc(hidden)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TokenizedTextAdmissionErrorV1 {
    /// Retriable graph capacity or inspection refusal.
    CapacityUnavailable,
    /// Unchanged ordinary provider validation error.
    Provider(TokenizedTextErrorV1),
}
impl From<BudgetUnavailable> for TokenizedTextAdmissionErrorV1 {
    fn from(_: BudgetUnavailable) -> Self {
        Self::CapacityUnavailable
    }
}
impl std::fmt::Display for TokenizedTextAdmissionErrorV1 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CapacityUnavailable => {
                f.write_str("tokenized construction admission unavailable")
            }
            Self::Provider(error) => std::fmt::Display::fmt(error, f),
        }
    }
}
impl std::error::Error for TokenizedTextAdmissionErrorV1 {}

impl TokenizedTextPartitionIndexV1 {
    /// Admit analyzer workspace, document copies, and exact posting structures
    /// in two sound phases before cloning configuration, analyzing fields, or
    /// allocating posting trees.
    #[doc(hidden)]
    pub fn rebuild_admitted_v1(
        config: &TokenizedTextConfigV1,
        partition: PartitionKeyHash,
        generation: ProjectionGeneration,
        frontier: CommitSequence,
        documents: &[TokenizedTextMutationV1],
        budget: &ProviderBudget,
    ) -> Result<ProviderAllocationOwner<Self>, TokenizedTextAdmissionErrorV1> {
        let mut scratch = budget.reserve(OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)?;
        let phase1_maximum = rebuild_phase1_maximum(scratch.inspection_scope()?, config, documents)
            .map_err(|_| BudgetUnavailable)?;
        drop(scratch);
        let mut work = budget.reserve(phase1_maximum)?;

        // Phase 1: validate mutations and analyze fields into `prepared` under
        // the already-reserved Phase 1 allowance.
        let mut seen = BTreeSet::new();
        if documents
            .iter()
            .any(|mutation| !seen.insert(hash_entity_key(mutation.key().as_bytes())))
        {
            return Err(TokenizedTextAdmissionErrorV1::Provider(
                TokenizedTextErrorV1::DuplicateDocumentMutation,
            ));
        }
        drop(seen);

        let mut prepared: Vec<(EntityKeyHash, DocumentV1)> = Vec::with_capacity(documents.len());
        for mutation in documents {
            let hash = hash_entity_key(mutation.key().as_bytes());
            match mutation {
                TokenizedTextMutationV1::Delete { .. } => {}
                TokenizedTextMutationV1::Upsert {
                    key,
                    fields,
                    output,
                } => {
                    if fields.iter().any(|(field, _)| !config.admits(*field)) {
                        return Err(TokenizedTextAdmissionErrorV1::Provider(
                            TokenizedTextErrorV1::UnknownField,
                        ));
                    }
                    let analyzed = analyze_fields(config.analyzer, fields)
                        .map_err(TokenizedTextAdmissionErrorV1::Provider)?;
                    let doc = DocumentV1::new(key.clone(), output.clone(), analyzed)
                        .map_err(TokenizedTextAdmissionErrorV1::Provider)?;
                    prepared.push((hash, doc));
                }
            }
        }
        if prepared.len() > MAX_TOKENIZED_DOCUMENTS_V1 {
            return Err(TokenizedTextAdmissionErrorV1::Provider(
                TokenizedTextErrorV1::PartitionLimit,
            ));
        }

        // Phase 2: measure exact per-term document counts and position capacities
        // from the analyzed documents (borrowing `&str` with zero String clones),
        // then admit the exact posting structures before inserting any postings.
        let phase2_maximum = {
            let mut posting_doc_counts: BTreeMap<(FieldId, &str), usize> = BTreeMap::new();
            let mut doc_term_freqs: BTreeMap<(FieldId, &str), usize> = BTreeMap::new();
            let mut positions_bytes = 0u64;
            for (_, doc) in &prepared {
                doc_term_freqs.clear();
                for (&field, analyzed) in &doc.fields {
                    for term in &analyzed.terms {
                        *doc_term_freqs.entry((field, term.as_str())).or_insert(0) += 1;
                    }
                }
                for ((field, term), freq) in &doc_term_freqs {
                    *posting_doc_counts.entry((*field, *term)).or_insert(0) += 1;
                    let cap_bytes =
                        mul(2 * size_of::<u32>(), *freq).map_err(|_| BudgetUnavailable)?;
                    let bound = riffdb_types::owned_allocation_capacity_bound_v1(
                        cap_bytes,
                        align_of::<u32>(),
                    )
                    .map_err(|_| BudgetUnavailable)?;
                    positions_bytes = positions_bytes
                        .checked_add(bound)
                        .ok_or(BudgetUnavailable)?;
                }
            }
            let report = OwnedCapacityInspectionV1::preview_with(
                work.inspection_scope()?,
                |inspection| {
                    inspection.prospective_single_btree::<(FieldId, String), BTreeMap<EntityKeyHash, TokenizedPostingV1>>(
                        posting_doc_counts.len(),
                    )?;
                    for ((_, term), &doc_count) in &posting_doc_counts {
                        inspection.allocation(term.len(), align_of::<u8>())?;
                        inspection
                            .prospective_single_btree::<EntityKeyHash, TokenizedPostingV1>(
                                doc_count,
                            )?;
                    }
                    Ok(())
                },
            )
            .map_err(|_| BudgetUnavailable)?;
            report
                .unshared_bytes()
                .checked_add(positions_bytes)
                .ok_or(BudgetUnavailable)?
        };
        let phase2 = budget.reserve(phase2_maximum)?;
        work.absorb(phase2)?;

        let mut provider = Self::new(config.clone(), partition, generation);
        for (hash, doc) in prepared {
            provider.document_checkpoint_bytes = provider
                .document_checkpoint_bytes
                .checked_add(doc.checkpoint_bytes)
                .ok_or(TokenizedTextAdmissionErrorV1::Provider(
                    TokenizedTextErrorV1::CheckpointLimit,
                ))?;
            add_document_to_postings(
                &mut provider.postings,
                &mut provider.posting_checkpoint_bytes,
                hash,
                &doc,
            )
            .map_err(TokenizedTextAdmissionErrorV1::Provider)?;
            add_document_to_field_totals(&mut provider.field_totals, &doc)
                .map_err(TokenizedTextAdmissionErrorV1::Provider)?;
            provider.documents.insert(hash, doc);
        }
        provider.frontier = Some(frontier);
        provider
            .validate_checkpoint_bounds()
            .map_err(TokenizedTextAdmissionErrorV1::Provider)?;
        work.settle_owned_value(provider).map_err(Into::into)
    }
}

impl TokenizedTextPartitionIndexV1 {
    /// Inspect supported checkpoint lengths and decoded capacity before ordinary
    /// recovery constructs documents or redundant posting dictionaries.
    #[doc(hidden)]
    pub fn from_checkpoint_bytes_admitted_v1(
        bytes: &[u8],
        budget: &ProviderBudget,
    ) -> Result<ProviderAllocationOwner<Self>, TokenizedTextAdmissionErrorV1> {
        if bytes.len() < 90 || bytes.len() > super::MAX_TOKENIZED_CHECKPOINT_BYTES_V1 {
            return Err(TokenizedTextAdmissionErrorV1::Provider(
                TokenizedTextErrorV1::InvalidCheckpoint,
            ));
        }
        let mut scratch = budget.reserve(OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)?;
        let maximum =
            recovery_maximum(scratch.inspection_scope()?, bytes).map_err(|_| BudgetUnavailable)?;
        drop(scratch);
        let work = budget.reserve(maximum)?;
        let provider =
            Self::from_checkpoint_bytes(bytes).map_err(TokenizedTextAdmissionErrorV1::Provider)?;
        work.settle_owned_value(provider).map_err(Into::into)
    }
}

fn recovery_maximum(
    mut scope: riffdb_types::OwnedCapacityInspectionScopeV1<'_>,
    bytes: &[u8],
) -> Result<u64, OwnedCapacityInspectionErrorV1> {
    let report = OwnedCapacityInspectionV1::preview_with(scope.reborrow(), |inspection| {
        let mut reader = super::Reader::new(bytes);
        reader
            .take(88)
            .map_err(|_| OwnedCapacityInspectionErrorV1)?;
        let fields = usize::from(reader.u16().map_err(|_| OwnedCapacityInspectionErrorV1)?);
        if fields == 0 || fields > 1024 {
            return Err(OwnedCapacityInspectionErrorV1);
        }
        reader
            .take(mul(6, fields)?)
            .map_err(|_| OwnedCapacityInspectionErrorV1)?;
        inspection.allocation(
            mul(size_of::<super::TokenizedTextFieldV1>(), fields)?,
            align_of::<super::TokenizedTextFieldV1>(),
        )?;
        inspection.prospective_btree::<FieldId, u64>(fields)?;
        let documents = count(&mut reader)?;
        if documents > super::MAX_TOKENIZED_DOCUMENTS_V1 {
            return Err(OwnedCapacityInspectionErrorV1);
        }
        inspection.prospective_btree::<EntityKeyHash, DocumentV1>(documents)?;
        for _ in 0..documents {
            reader
                .take(32)
                .map_err(|_| OwnedCapacityInspectionErrorV1)?;
            let key = reader
                .bytes_u16()
                .map_err(|_| OwnedCapacityInspectionErrorV1)?;
            inspection.allocation(key.len(), align_of::<u8>())?;
            let output = reader
                .bytes_u32()
                .map_err(|_| OwnedCapacityInspectionErrorV1)?;
            if output.len() > super::MAX_TOKENIZED_OUTPUT_BYTES_V1 {
                return Err(OwnedCapacityInspectionErrorV1);
            }
            let heap =
                riffdb_types::inspect_canonical_decode_capacity_v1(output)?.owned_heap_bytes();
            inspection.allocation(
                usize::try_from(heap).map_err(|_| OwnedCapacityInspectionErrorV1)?,
                align_of::<usize>(),
            )?;
            let analyzed_fields =
                usize::from(reader.u16().map_err(|_| OwnedCapacityInspectionErrorV1)?);
            if analyzed_fields > fields {
                return Err(OwnedCapacityInspectionErrorV1);
            }
            inspection.prospective_btree::<FieldId, AnalyzedFieldV1>(analyzed_fields)?;
            let mut total = 0;
            for _ in 0..analyzed_fields {
                reader.take(8).map_err(|_| OwnedCapacityInspectionErrorV1)?;
                let terms = count(&mut reader)?;
                total = add(total, terms)?;
                if total > super::MAX_TOKENIZED_TERMS_PER_DOCUMENT_V1 {
                    return Err(OwnedCapacityInspectionErrorV1);
                }
                inspection.allocation(mul(size_of::<String>(), terms)?, align_of::<String>())?;
                // Reconstruction builds one posting entry per occurrence in
                // the worst case, independently of encoded redundant postings.
                inspection.prospective_btree::<(FieldId, String), BTreeMap<EntityKeyHash, TokenizedPostingV1>>(terms)?;
                // Each term may own a separate posting-document tree: admit
                // its root as well as its member node and allocator metadata.
                inspection
                    .prospective_btree::<EntityKeyHash, TokenizedPostingV1>(mul(2, terms)?)?;
                inspection.allocation(mul(512, terms)?, align_of::<usize>())?;
                inspection.allocation(
                    add(mul(6 * size_of::<u32>(), terms)?, mul(512, terms)?)?,
                    align_of::<u32>(),
                )?;
                for _ in 0..terms {
                    reader.take(4).map_err(|_| OwnedCapacityInspectionErrorV1)?;
                    let term = reader
                        .bytes_u16()
                        .map_err(|_| OwnedCapacityInspectionErrorV1)?;
                    inspection.allocation(add(mul(2, term.len())?, 512)?, align_of::<u8>())?;
                }
            }
        }
        let posting_count = count(&mut reader)?;
        if posting_count > reader.remaining() / 10 {
            return Err(OwnedCapacityInspectionErrorV1);
        }
        inspection
            .prospective_btree::<(FieldId, String), BTreeMap<EntityKeyHash, TokenizedPostingV1>>(
                posting_count,
            )?;
        for _ in 0..posting_count {
            reader.take(4).map_err(|_| OwnedCapacityInspectionErrorV1)?;
            let term = reader
                .bytes_u16()
                .map_err(|_| OwnedCapacityInspectionErrorV1)?;
            inspection.allocation(term.len(), align_of::<u8>())?;
            let documents = count(&mut reader)?;
            if documents > super::MAX_TOKENIZED_DOCUMENTS_V1 {
                return Err(OwnedCapacityInspectionErrorV1);
            }
            inspection.prospective_btree::<EntityKeyHash, TokenizedPostingV1>(documents)?;
            for _ in 0..documents {
                reader
                    .take(36)
                    .map_err(|_| OwnedCapacityInspectionErrorV1)?;
                let positions = count(&mut reader)?;
                if positions > super::MAX_TOKENIZED_TERMS_PER_DOCUMENT_V1
                    || positions > reader.remaining() / 4
                {
                    return Err(OwnedCapacityInspectionErrorV1);
                }
                let position_bytes = mul(size_of::<u32>(), positions)?;
                reader
                    .take(position_bytes)
                    .map_err(|_| OwnedCapacityInspectionErrorV1)?;
                inspection.allocation(position_bytes, align_of::<u32>())?;
            }
        }
        if !reader.is_finished() {
            return Err(OwnedCapacityInspectionErrorV1);
        }
        inspection.allocation(
            size_of::<ProviderAllocation<TokenizedTextPartitionIndexV1>>() + 4096,
            align_of::<ProviderAllocation<TokenizedTextPartitionIndexV1>>(),
        )?;
        Ok(())
    })?;
    if !report.shared_allocations().is_empty() {
        return Err(OwnedCapacityInspectionErrorV1);
    }
    report
        .unshared_bytes()
        .checked_add(OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
        .ok_or(OwnedCapacityInspectionErrorV1)
}
fn count(reader: &mut super::Reader<'_>) -> Result<usize, OwnedCapacityInspectionErrorV1> {
    usize::try_from(reader.u32().map_err(|_| OwnedCapacityInspectionErrorV1)?)
        .map_err(|_| OwnedCapacityInspectionErrorV1)
}

/// Strict upper bound on `unicode_words().count()` for an ASCII string: every
/// UAX #29 word contains at least one alphanumeric byte, and contiguous ASCII
/// alphanumeric bytes never split into multiple words (punctuation like `'` or
/// `.` can only merge runs, never split one).
fn ascii_word_count_upper_bound(value: &str) -> usize {
    let mut runs = 0usize;
    let mut in_run = false;
    for byte in value.bytes() {
        let alnum = byte.is_ascii_alphanumeric();
        if alnum && !in_run {
            runs += 1;
        }
        in_run = alnum;
    }
    runs
}

fn rebuild_phase1_maximum(
    mut scope: riffdb_types::OwnedCapacityInspectionScopeV1<'_>,
    config: &TokenizedTextConfigV1,
    documents: &[TokenizedTextMutationV1],
) -> Result<u64, OwnedCapacityInspectionErrorV1> {
    let report = OwnedCapacityInspectionV1::preview_with(scope.reborrow(), |inspection| {
        inspection.visit(config)?;
        inspection.visit(config)?;
        inspection.prospective_single_btree::<FieldId, u64>(config.fields.len())?;
        inspection.prospective_single_btree::<EntityKeyHash, DocumentV1>(documents.len())?;
        inspection.prospective_single_btree::<EntityKeyHash, ()>(documents.len())?;
        // Transient `prepared` vector during Phase 1 analysis.
        inspection.allocation(
            mul(size_of::<(EntityKeyHash, DocumentV1)>(), documents.len())?,
            align_of::<(EntityKeyHash, DocumentV1)>(),
        )?;
        let mut total_terms = 0usize;
        let mut max_doc_terms = 0usize;
        let mut max_field_term_bytes = 0usize;
        for document in documents {
            let TokenizedTextMutationV1::Upsert {
                key,
                fields,
                output,
            } = document
            else {
                continue;
            };
            inspection.visit(key)?;
            inspection.visit(output)?;
            inspection.prospective_single_btree::<FieldId, AnalyzedFieldV1>(fields.len())?;
            let output_len = riffdb_types::canonical_record_encoded_len(output)
                .map_err(|_| OwnedCapacityInspectionErrorV1)?;
            inspection.allocation(output_len, align_of::<u8>())?;
            let mut doc_terms = 0usize;
            for (_, value) in fields {
                let (terms, term_bytes) = match config.analyzer {
                    TextAnalyzerV1::KeywordV1 => (1, value.len()),
                    // Word spans are disjoint nonempty UTF-8 slices. For ASCII
                    // text, folding only lowercases A..=Z (1x expansion) and
                    // word count is strictly bounded by alphanumeric runs. For
                    // non-ASCII text, charge full frozen expansion and byte count.
                    TextAnalyzerV1::StandardV1
                    | TextAnalyzerV1::EnglishStemV1
                    | TextAnalyzerV1::EnglishStemV2 => {
                        if value.is_ascii() {
                            (ascii_word_count_upper_bound(value), value.len())
                        } else {
                            (
                                value.len(),
                                mul(value.len(), UNICODE_FOLD_V1_MAXIMUM_EXPANSION)?,
                            )
                        }
                    }
                };
                doc_terms = add(doc_terms, terms)?;
                total_terms = add(total_terms, terms)?;
                if term_bytes > max_field_term_bytes {
                    max_field_term_bytes = term_bytes;
                }
                inspection
                    .allocation(mul(2 * size_of::<String>(), terms)?, align_of::<String>())?;
                // Analyzer-owned `analyzed.terms` Strings (one String allocation
                // per term: `2 * 2 * len + 258` bounded by `4 * term_bytes + 132 * terms`
                // inside `allocation_upper_bound`'s 2x factor).
                inspection.allocation(
                    add(mul(4, term_bytes)?, mul(132, terms)?)?,
                    align_of::<u8>(),
                )?;
            }
            if doc_terms > max_doc_terms {
                max_doc_terms = doc_terms;
            }
        }
        // Transient Phase 2 census maps (`posting_doc_counts` + `doc_term_freqs`)
        // borrowing `&str` from `prepared`.
        inspection.prospective_single_btree::<(FieldId, &str), usize>(total_terms)?;
        inspection.prospective_single_btree::<(FieldId, &str), usize>(max_doc_terms)?;
        if matches!(
            config.analyzer,
            TextAnalyzerV1::StandardV1
                | TextAnalyzerV1::EnglishStemV1
                | TextAnalyzerV1::EnglishStemV2
        ) {
            // NFKC's bounded decomposition/recomposition workspace,
            // stable-sort scratch and successive String growth are allocated
            // per single field analyzed sequentially, then dropped before the
            // next field. Charging 256 bytes per expanded byte of the largest
            // field bounds the transient normalization peak soundly without
            // multiplying transient scratch by total document count.
            inspection.allocation(mul(256, max_field_term_bytes)?, align_of::<usize>())?;
        }
        inspection.allocation(
            size_of::<ProviderAllocation<TokenizedTextPartitionIndexV1>>() + 4096,
            align_of::<ProviderAllocation<TokenizedTextPartitionIndexV1>>(),
        )?;
        Ok(())
    })?;
    if !report.shared_allocations().is_empty() {
        return Err(OwnedCapacityInspectionErrorV1);
    }
    report
        .unshared_bytes()
        .checked_add(OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
        .ok_or(OwnedCapacityInspectionErrorV1)
}
fn add(a: usize, b: usize) -> Result<usize, OwnedCapacityInspectionErrorV1> {
    a.checked_add(b).ok_or(OwnedCapacityInspectionErrorV1)
}
fn mul(a: usize, b: usize) -> Result<usize, OwnedCapacityInspectionErrorV1> {
    a.checked_mul(b).ok_or(OwnedCapacityInspectionErrorV1)
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1;
    use riffdb_types::exact_provider_budget_v1::ProviderBudget;

    #[test]
    fn tokenized_rebuild_admission_matches_both_analyzers_and_final_capture() {
        for analyzer in [TextAnalyzerV1::KeywordV1, TextAnalyzerV1::StandardV1] {
            for text in [
                "".to_owned(),
                "shared shared shared".to_owned(),
                "Straße ﬁle İ Σ".to_owned(),
                "日本語 cafe\u{0301}".to_owned(),
                (0..64)
                    .map(|index| format!("word{index} "))
                    .collect::<String>(),
            ] {
                let budget = ProviderBudget::new();
                let config = TokenizedTextConfigV1::new(
                    [1; 32],
                    analyzer,
                    vec![TokenizedTextFieldV1::new(FieldId::new(1).unwrap(), 1).unwrap()],
                )
                .unwrap();
                let mut builder = riffdb_types::EntityKeyBuilder::new(
                    riffdb_types::EntityTypeId::new(1).unwrap(),
                );
                builder.push_u32(1).unwrap();
                let changes = vec![
                    TokenizedTextMutationV1::upsert(
                        builder.finish().unwrap(),
                        vec![(FieldId::new(1).unwrap(), text.to_owned())],
                        CanonicalRecord::new(vec![]).unwrap(),
                    )
                    .unwrap(),
                ];
                let partition = PartitionKeyHash::from_bytes([2; 32]);
                let generation = ProjectionGeneration::new(1).unwrap();
                let head = CommitSequence::new(1).unwrap();
                let expected = TokenizedTextPartitionIndexV1::rebuild(
                    config.clone(),
                    partition,
                    generation,
                    head,
                    &changes,
                )
                .unwrap();
                let provider = TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
                    &config, partition, generation, head, &changes, &budget,
                )
                .unwrap();
                assert_eq!(&*provider, &expected);
                assert_eq!(
                    provider.to_checkpoint_bytes().unwrap(),
                    expected.to_checkpoint_bytes().unwrap()
                );
                let encoded = provider.to_checkpoint_bytes().unwrap();
                let admitted_encoded = provider.to_checkpoint_bytes_admitted_v1(&budget).unwrap();
                assert_eq!(&*admitted_encoded, &encoded);
                drop(admitted_encoded);
                // Recovery simultaneously retains documents, decoded redundant
                // postings and independently rebuilt postings. The rebuilt
                // position capacities also bound the exact encoded vectors.
                let mut scratch = budget
                    .reserve(OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1)
                    .unwrap();
                let maximum =
                    super::recovery_maximum(scratch.inspection_scope().unwrap(), &encoded).unwrap();
                let peak = riffdb_types::OwnedCapacityInspectionV1::preview_with(
                    scratch.inspection_scope().unwrap(),
                    |inspection| {
                        inspection.visit(&expected)?;
                        inspection.visit(&expected.postings)
                    },
                )
                .unwrap();
                assert!(
                    maximum
                        >= peak.unshared_bytes()
                            + riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1
                );
                drop(peak);
                drop(scratch);
                let recovered = TokenizedTextPartitionIndexV1::from_checkpoint_bytes_admitted_v1(
                    &encoded, &budget,
                )
                .unwrap();
                assert_eq!(&*recovered, &expected);
                drop(recovered);
                let retained = budget.observation().unwrap().owned_bytes;
                let mut invalid_field = encoded.clone();
                invalid_field[90..94].fill(0);
                let mut changed_posting = encoded.clone();
                *changed_posting.last_mut().unwrap() ^= 1;
                let mut trailing = encoded.clone();
                trailing.push(0);
                for corrupt in [
                    &encoded[..encoded.len() - 1],
                    invalid_field.as_slice(),
                    changed_posting.as_slice(),
                    trailing.as_slice(),
                ] {
                    assert!(TokenizedTextPartitionIndexV1::from_checkpoint_bytes(corrupt).is_err());
                    assert!(
                        TokenizedTextPartitionIndexV1::from_checkpoint_bytes_admitted_v1(
                            corrupt, &budget
                        )
                        .is_err()
                    );
                    assert_eq!(budget.observation().unwrap().owned_bytes, retained);
                    assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
                }
                let available = riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES
                    - retained
                    - budget.observation().unwrap().fixed_owner_bytes;
                let occupied = budget
                    .reserve(
                        available - riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1 - 1,
                    )
                    .unwrap();
                assert!(matches!(
                    TokenizedTextPartitionIndexV1::from_checkpoint_bytes_admitted_v1(
                        &encoded, &budget
                    ),
                    Err(TokenizedTextAdmissionErrorV1::CapacityUnavailable)
                ));
                assert_eq!(budget.observation().unwrap().owned_bytes, retained);
                assert_eq!(budget.observation().unwrap().reservations, 1);
                drop(occupied);
                let capture = provider.clone();
                drop(provider);
                assert!(budget.observation().unwrap().owned_bytes > 0);
                drop(capture);
                assert_eq!(budget.observation().unwrap().owned_bytes, 0);
                assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
            }
        }
    }
    #[test]
    fn tokenized_rebuild_pressure_and_invalid_population_release_admission() {
        let budget = ProviderBudget::new();
        let config = TokenizedTextConfigV1::new(
            [1; 32],
            TextAnalyzerV1::StandardV1,
            vec![TokenizedTextFieldV1::new(FieldId::new(1).unwrap(), 1).unwrap()],
        )
        .unwrap();
        let mut documents = Vec::new();
        for id in 0..4 {
            let mut builder =
                riffdb_types::EntityKeyBuilder::new(riffdb_types::EntityTypeId::new(1).unwrap());
            builder.push_u32(id).unwrap();
            documents.push(
                TokenizedTextMutationV1::upsert(
                    builder.finish().unwrap(),
                    vec![(
                        FieldId::new(1).unwrap(),
                        "shared ﬁle cafe\u{0301}".to_owned(),
                    )],
                    CanonicalRecord::new(vec![]).unwrap(),
                )
                .unwrap(),
            );
        }
        let partition = PartitionKeyHash::from_bytes([2; 32]);
        let generation = ProjectionGeneration::new(1).unwrap();
        let head = CommitSequence::new(1).unwrap();
        let available = riffdb_types::exact_provider_budget_v1::EXACT_PROVIDER_BUDGET_BYTES
            - budget.observation().unwrap().fixed_owner_bytes;
        let occupied = budget
            .reserve(available - riffdb_types::OWNED_CAPACITY_INSPECTION_SCRATCH_BYTES_V1 - 1)
            .unwrap();
        assert!(matches!(
            TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
                &config, partition, generation, head, &documents, &budget
            ),
            Err(TokenizedTextAdmissionErrorV1::CapacityUnavailable)
        ));
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reservations, 1);
        drop(occupied);
        let expected = TokenizedTextPartitionIndexV1::rebuild(
            config.clone(),
            partition,
            generation,
            head,
            &documents,
        )
        .unwrap();
        let admitted = TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
            &config, partition, generation, head, &documents, &budget,
        )
        .unwrap();
        assert_eq!(&*admitted, &expected);
        drop(admitted);
        documents.push(documents[0].clone());
        assert!(matches!(
            TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
                &config, partition, generation, head, &documents, &budget
            ),
            Err(TokenizedTextAdmissionErrorV1::Provider(
                TokenizedTextErrorV1::DuplicateDocumentMutation
            ))
        ));
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    #[test]
    fn tokenized_rebuild_admits_realistic_multi_sentence_partition_without_nfkc_overcharge() {
        let budget = ProviderBudget::new();
        let config = TokenizedTextConfigV1::new(
            [7; 32],
            TextAnalyzerV1::EnglishStemV2,
            vec![TokenizedTextFieldV1::new(FieldId::new(1).unwrap(), 10).unwrap()],
        )
        .unwrap();
        let body = "Incident report on search-indexer in us-central1: consensus monitor observed repeated raft leader election churn while quorum heartbeats exceeded timeout budgets across availability zones. Operators inspected voter term transitions and follower append latency to stabilize cluster leadership.";
        let mut documents = Vec::with_capacity(1_000);
        for id in 1..=1_000_u32 {
            let mut builder =
                riffdb_types::EntityKeyBuilder::new(riffdb_types::EntityTypeId::new(1).unwrap());
            builder.push_u32(id).unwrap();
            documents.push(
                TokenizedTextMutationV1::upsert(
                    builder.finish().unwrap(),
                    vec![(FieldId::new(1).unwrap(), format!("{body} #{id:04}"))],
                    CanonicalRecord::new(vec![]).unwrap(),
                )
                .unwrap(),
            );
        }
        let admitted = TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
            &config,
            PartitionKeyHash::from_bytes([9; 32]),
            ProjectionGeneration::new(1).unwrap(),
            CommitSequence::new(1).unwrap(),
            &documents,
            &budget,
        )
        .expect("1,000 multi-sentence ASCII English docs must fit within ProviderBudget");
        assert_eq!(admitted.document_count(), 1_000);
        drop(admitted);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }

    #[test]
    fn ten_concurrent_2000_doc_fts_and_hybrid_slots_fit_within_provider_budget() {
        let budget = ProviderBudget::new();
        let config = TokenizedTextConfigV1::new(
            [11; 32],
            TextAnalyzerV1::EnglishStemV2,
            vec![TokenizedTextFieldV1::new(FieldId::new(1).unwrap(), 10).unwrap()],
        )
        .unwrap();
        let body = "Incident 00001 on search-indexer in us-central1: Disaster recovery drill validated archive checksum manifests before executing point-in-time restore from object bucket storage. History incarnation fencing invalidated stale client cursors after offline recovery.";
        let vec_384 = riffdb_types::CanonicalVector::new(vec![0.05_f32; 384]).unwrap();

        let make_docs = |with_vec: bool| {
            let mut docs = Vec::with_capacity(2_000);
            for id in 1..=2_000_u32 {
                let mut builder = riffdb_types::EntityKeyBuilder::new(
                    riffdb_types::EntityTypeId::new(1).unwrap(),
                );
                builder.push_u32(id).unwrap();
                let mut out_fields = vec![
                    (FieldId::new(1).unwrap(), CanonicalValue::U64(u64::from(id))),
                    (
                        FieldId::new(2).unwrap(),
                        CanonicalValue::string(format!("{body} #{id:04}")).unwrap(),
                    ),
                ];
                if with_vec {
                    out_fields.push((
                        FieldId::new(3).unwrap(),
                        CanonicalValue::Vector(vec_384.clone()),
                    ));
                }
                docs.push(
                    TokenizedTextMutationV1::upsert(
                        builder.finish().unwrap(),
                        vec![(FieldId::new(1).unwrap(), format!("{body} #{id:04}"))],
                        CanonicalRecord::new(out_fields).unwrap(),
                    )
                    .unwrap(),
                );
            }
            docs
        };

        let fts_docs = make_docs(false);
        let hybrid_docs = make_docs(true);
        let mut retained = Vec::new();
        for org_idx in 0..5_u8 {
            for (slot_kind, docs) in [(0_u8, &fts_docs), (1_u8, &hybrid_docs)] {
                let admitted = TokenizedTextPartitionIndexV1::rebuild_admitted_v1(
                    &config,
                    PartitionKeyHash::from_bytes([org_idx * 2 + slot_kind + 1; 32]),
                    ProjectionGeneration::new(1).unwrap(),
                    CommitSequence::new(1).unwrap(),
                    docs,
                    &budget,
                )
                .unwrap_or_else(|e| {
                    panic!("org {org_idx} slot {slot_kind} (2,000 docs) must fit within ProviderBudget: {e:?}")
                });
                let ckpt = admitted
                    .to_checkpoint_bytes_admitted_v1(&budget)
                    .unwrap_or_else(|e| {
                        panic!("org {org_idx} slot {slot_kind} checkpoint must fit: {e:?}")
                    });
                assert!(!ckpt.is_empty());
                drop(ckpt);
                retained.push(admitted);
            }
        }
        assert_eq!(retained.len(), 10);

        // Also retain 5 concurrent 500-log `LongPatternPartitionV1` slots (and
        // their checkpoints) in the exact same `ProviderBudget`, matching the
        // 15-slot multi-org full fair benchmark topology.
        let lp_bounds = riffdb_types::LongPatternBoundsV1::new(
            256, 2048, 500, 16_777_216, 65_535, 262_144, 16_777_216, 256, 256, 128, 128, 500,
            16_777_216, 200,
        )
        .unwrap();
        let mut retained_lp = Vec::new();
        for org_idx in 0..5_u8 {
            let mut builder = crate::AdmittedLongPatternBuilderV1::new(
                riffdb_types::LongPatternProfileV1::UnicodeFoldV1,
                lp_bounds,
                &budget,
            )
            .unwrap_or_else(|e| panic!("org {org_idx} long pattern builder new failed: {e:?}"));
            for log_id in 1..=500_u32 {
                let mut key_b = riffdb_types::EntityKeyBuilder::new(
                    riffdb_types::EntityTypeId::new(2).unwrap(),
                );
                key_b.push_u32(u32::from(org_idx) * 1000 + log_id).unwrap();
                let key_hash = riffdb_types::EntityKeyHash::from_bytes(
                    *riffdb_types::hash_entity_key(key_b.finish().unwrap().as_bytes()).as_bytes(),
                );
                let line = format!(
                    "error [conn-400{}] svc=search-indexer region=us-central1 leader lease timeout seq={log_id}",
                    log_id % 10
                );
                builder
                    .upsert(key_hash, &line, line.as_bytes())
                    .unwrap_or_else(|e| panic!("org {org_idx} log {log_id} upsert failed: {e:?}"));
            }
            let settled_lp = builder
                .finish()
                .unwrap_or_else(|e| panic!("org {org_idx} long pattern finish failed: {e:?}"));
            let ckpt = settled_lp
                .to_checkpoint_bytes_admitted_v1(&budget)
                .unwrap_or_else(|e| panic!("org {org_idx} long pattern ckpt failed: {e:?}"));
            assert!(!ckpt.is_empty());
            drop(ckpt);
            retained_lp.push(settled_lp);
        }
        assert_eq!(retained_lp.len(), 5);
        drop(retained_lp);
        drop(retained);
        assert_eq!(budget.observation().unwrap().owned_bytes, 0);
        assert_eq!(budget.observation().unwrap().reserved_bytes, 0);
    }
}
