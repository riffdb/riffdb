#![forbid(unsafe_code)]

//! End-to-end front door for vector-bearing contracts (VEC-001, ADR-0091).
//!
//! The unit test `vector_field_compiles_to_vector_typed_entity_field` stops at
//! `lower_schema`; these tests exercise the complete public pipeline —
//! `compile_contract_source` through bundle assembly, canonical encoding, and
//! decode — which is exactly where the hardcoded JSON-schema preflight size
//! and the dropped vector dimension previously broke every vector contract.

use riffdb_contract_compiler::{
    compile_contract_source, compile_contract_successor, compile_contract_successor_over_history,
};
use riffdb_contract_ir::{
    BUNDLE_FORMAT_VERSION_V12, BUNDLE_FORMAT_VERSION_V15, ContractBundle,
    EXECUTABLE_IR_VERSION_V12, EXECUTABLE_IR_VERSION_V15, GRAMMAR_VERSION_V12, GRAMMAR_VERSION_V15,
    Instruction, ValueTypeTag,
};

fn vector_contract(dimension: u32) -> String {
    format!(
        r#"
contract Docs version 1 {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    field body: string<65536>
    vector_field embedding({dimension}, cosine, (title, body), staleness_slo 60)
  }}
}}
"#
    )
}

fn production_vector_contract(
    model: &str,
    version: &str,
    replay_age_seconds: u64,
    replay_bytes: u64,
    replay_backlog: u64,
) -> String {
    format!(
        r#"
contract Docs version 1 {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    field body: string<65536>
    vector_field embedding(128, cosine, (title, body), staleness_slo 60, model "{model}", current_version "{version}", replay_age_seconds {replay_age_seconds}, replay_bytes {replay_bytes}, replay_backlog {replay_backlog})
  }}
}}
"#
    )
}

fn embedding_command_contract(effect: &str, production: bool) -> String {
    let production = if production {
        r#", model "embed-v1", current_version "2026-08-21", replay_age_seconds 86400, replay_bytes 1073741824, replay_backlog 100000"#
    } else {
        ""
    };
    format!(
        r#"
contract Docs version 1 {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    vector_field embedding(128, cosine, (title), staleness_slo 60{production})
  }}

  aggregate Documents {{
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }}

  command SetDocumentEmbedding {{
    input request_id: string<128>
    input org_id: uuid
    input doc_id: uuid
    input embedding: vector<128>
    input submitted_model: string<128>
    input submitted_version: string<128>
    idempotency_key request_id
    mutate Document(org_id, doc_id) as doc else Missing {{ doc_id: doc_id }}
    {effect}
    return Embedded {{ document: doc }}
  }}
}}
"#
    )
}

#[test]
fn production_embedding_command_lowers_to_one_v15_instruction_and_round_trips() {
    let source = embedding_command_contract(
        "embed doc.embedding = embedding from (submitted_model, submitted_version)",
        true,
    );
    let bundle = compile_contract_source(&source).expect("production embedding command compiles");
    assert_eq!(bundle.ir_version(), EXECUTABLE_IR_VERSION_V15);
    let instruction = bundle.commands()[0]
        .instructions()
        .iter()
        .find(|instruction| matches!(instruction, Instruction::SetEmbedding { .. }))
        .expect("one compiler-sealed embedding instruction");
    let Instruction::SetEmbedding {
        binding,
        field,
        value,
        model_identity,
        model_version,
    } = instruction
    else {
        unreachable!();
    };
    assert_eq!(binding.get(), 0);
    assert_ne!(value, model_identity);
    assert_ne!(model_identity, model_version);
    let document = &bundle.schema().entities()[0];
    assert_eq!(
        field.get(),
        document
            .record()
            .fields()
            .iter()
            .find(|candidate| candidate.name() == "embedding")
            .expect("embedding field")
            .id()
            .get()
    );
    let decoded = ContractBundle::decode(bundle.canonical_bytes()).expect("V15 command decodes");
    assert_eq!(decoded.bundle_hash(), bundle.bundle_hash());
    assert!(matches!(
        decoded.commands()[0].instructions()[0],
        Instruction::SetEmbedding { .. }
    ));
}

#[test]
fn production_vectors_reject_generic_set_and_nonproduction_embed_at_the_target_span() {
    for (effect, production) in [
        ("set doc.embedding = embedding", true),
        (
            "embed doc.embedding = embedding from (submitted_model, submitted_version)",
            false,
        ),
    ] {
        let source = embedding_command_contract(effect, production);
        let diagnostics =
            compile_contract_source(&source).expect_err("unsafe vector write rejects");
        let diagnostic = diagnostics
            .semantic()
            .unwrap_or_else(|| panic!("semantic diagnostic: {diagnostics}"))
            .as_slice()
            .iter()
            .find(|diagnostic| diagnostic.code().as_str() == "RDB-C013")
            .unwrap_or_else(|| panic!("invalid mutation diagnostic: {diagnostics}"));
        let span = diagnostic.primary_span();
        assert_eq!(
            &source[span.start() as usize..span.end() as usize],
            "doc.embedding"
        );
    }
}

#[test]
fn production_vector_configuration_allocates_v15_and_round_trips() {
    let source = production_vector_contract(
        "text-embedding-3-small",
        "2026-08-21",
        86_400,
        1_073_741_824,
        100_000,
    );
    let bundle = compile_contract_source(&source).expect("production vector compiles");
    assert_eq!(bundle.format_version(), BUNDLE_FORMAT_VERSION_V15);
    assert_eq!(bundle.grammar_version(), GRAMMAR_VERSION_V15);
    assert_eq!(bundle.ir_version(), EXECUTABLE_IR_VERSION_V15);
    let spec = &bundle.schema().vector_production_specs()[0];
    assert_eq!(spec.metadata().model_identity(), "text-embedding-3-small");
    assert_eq!(spec.metadata().model_version(), "2026-08-21");
    assert_eq!(spec.replay_age_seconds(), 86_400);
    assert_eq!(spec.replay_bytes(), 1_073_741_824);
    assert_eq!(spec.replay_backlog(), 100_000);

    let decoded = ContractBundle::decode(bundle.canonical_bytes()).expect("V15 decodes");
    assert_eq!(
        decoded.schema().vector_production_specs(),
        bundle.schema().vector_production_specs()
    );
    assert_eq!(decoded.bundle_hash(), bundle.bundle_hash());
}

#[test]
fn production_vector_bounds_are_source_spanned() {
    for (age, bytes, backlog, rejected) in [
        (0, 1024, 100, "0"),
        (86_400, 0, 100, "0"),
        (86_400, 1024, 0, "0"),
        (
            riffdb_contract_ir::MAX_VECTOR_REPLAY_AGE_SECONDS + 1,
            1024,
            100,
            "31536001",
        ),
    ] {
        let source = production_vector_contract("model", "v1", age, bytes, backlog);
        let diagnostics = compile_contract_source(&source).expect_err("invalid replay bound");
        let diagnostic = &diagnostics
            .semantic()
            .expect("semantic diagnostic")
            .as_slice()[0];
        assert_eq!(diagnostic.code().as_str(), "RDB-C020");
        let span = diagnostic.primary_span();
        assert_eq!(
            &source[span.start() as usize..span.end() as usize],
            rejected
        );
    }
}

#[test]
fn production_vector_model_identity_is_bounded_and_nonempty() {
    for model in [String::new(), "x".repeat(257)] {
        let source = production_vector_contract(&model, "v1", 1, 1, 1);
        let diagnostics = compile_contract_source(&source).expect_err("invalid model identity");
        let diagnostic = &diagnostics
            .semantic()
            .expect("semantic diagnostic")
            .as_slice()[0];
        assert_eq!(diagnostic.code().as_str(), "RDB-C020");
    }
}

fn vector_ann_contract(threshold: u32, recall_target_bps: u32) -> String {
    format!(
        r#"
contract Docs version 1 {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    field body: string<65536>
    vector_field embedding(128, cosine, (title, body), staleness_slo 60, ann_threshold {threshold}, recall_target_bps {recall_target_bps})
  }}
}}
"#
    )
}

#[test]
fn ann_configuration_allocates_v12_and_round_trips() {
    let bundle = compile_contract_source(&vector_ann_contract(256, 9500)).expect("compiles");
    assert_eq!(bundle.format_version(), BUNDLE_FORMAT_VERSION_V12);
    assert_eq!(bundle.grammar_version(), GRAMMAR_VERSION_V12);
    assert_eq!(bundle.ir_version(), EXECUTABLE_IR_VERSION_V12);
    let spec = bundle.schema().vector_ann_specs()[0];
    assert_eq!(spec.row_threshold(), 256);
    assert_eq!(spec.recall_target_bps(), 9500);
    let decoded = ContractBundle::decode(bundle.canonical_bytes()).expect("V12 decodes");
    assert_eq!(decoded.schema().vector_ann_specs(), [spec]);
    assert_eq!(decoded.bundle_hash(), bundle.bundle_hash());
}

#[test]
fn checked_in_ann_fixture_pins_v12_bytes_and_hash() {
    let source = include_str!("../../../fixtures/compiler/vector-ann/contract.riff");
    let expected_bytes = include_bytes!("../../../fixtures/compiler/vector-ann/bundle.bin");
    let expected_hash =
        include_str!("../../../fixtures/compiler/vector-ann/bundle-hash.txt").trim_end();
    let compiled = compile_contract_source(source).expect("fixture compiles");
    assert_eq!(compiled.canonical_bytes(), expected_bytes);
    let rendered_hash: String = compiled
        .bundle_hash()
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(rendered_hash, expected_hash);
    let decoded = ContractBundle::decode(expected_bytes).expect("checked-in V12 fixture decodes");
    assert_eq!(decoded.bundle_hash(), compiled.bundle_hash());
    assert_eq!(decoded.schema().vector_ann_specs().len(), 1);
}

// req: BLK-018
#[test]
fn checked_in_production_embedding_fixture_pins_v15_bytes_hash_and_instruction() {
    let source = include_str!("../../../fixtures/compiler/production-embedding/contract.riff");
    let expected_bytes =
        include_bytes!("../../../fixtures/compiler/production-embedding/bundle.bin");
    let expected_hash =
        include_str!("../../../fixtures/compiler/production-embedding/bundle-hash.txt").trim_end();
    let expected_explain =
        include_str!("../../../fixtures/compiler/production-embedding/command-explain.txt");
    let compiled = compile_contract_source(source).expect("fixture compiles");
    assert_eq!(compiled.canonical_bytes(), expected_bytes);
    let rendered_hash: String = compiled
        .bundle_hash()
        .as_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(rendered_hash, expected_hash);
    let decoded = ContractBundle::decode(expected_bytes).expect("checked-in V15 fixture decodes");
    assert_eq!(decoded.bundle_hash(), compiled.bundle_hash());
    assert!(matches!(
        decoded.commands()[0].instructions()[0],
        Instruction::SetEmbedding { .. }
    ));
    assert_eq!(
        riffdb_contract_ir::CommandExplain::from_plan(&decoded.commands()[0]).render_text(),
        expected_explain
    );
}

#[test]
fn exact_only_vector_bundle_remains_pre_v12() {
    let bundle = compile_contract_source(&vector_contract(128)).expect("compiles");
    assert!(bundle.format_version() < BUNDLE_FORMAT_VERSION_V12);
    assert!(bundle.schema().vector_ann_specs().is_empty());
}

#[test]
fn ann_bounds_are_span_checked() {
    for valid_threshold in [65_537, 1_048_576] {
        compile_contract_source(&vector_ann_contract(valid_threshold, 9500))
            .expect("multi-segment ANN threshold up to 1,048,576 compiles");
    }
    for (threshold, recall, rejected) in [
        (0, 9500, "0"),
        (1_048_577, 9500, "1048577"),
        (256, 0, "0"),
        (256, 10_001, "10001"),
    ] {
        let source = vector_ann_contract(threshold, recall);
        let diagnostics = compile_contract_source(&source).expect_err("invalid ANN bound");
        let diagnostic = &diagnostics
            .semantic()
            .expect("semantic diagnostic")
            .as_slice()[0];
        assert_eq!(diagnostic.code().as_str(), "RDB-C020");
        let span = diagnostic.primary_span();
        assert_eq!(
            &source[span.start() as usize..span.end() as usize],
            rejected,
            "the invalid declaration value owns the primary span"
        );
    }
}

/// A contract declaring a `vector_field` MUST compile through the public
/// entry point. Reds if the JSON-schema size preflight and the rendered
/// vector node diverge again (M1).
#[test]
fn vector_field_contract_compiles_through_the_public_front_door() {
    let bundle = compile_contract_source(&vector_contract(128))
        .expect("a contract declaring a vector_field must compile");
    let entity = &bundle.schema().entities()[0];
    let embedding = entity
        .record()
        .fields()
        .iter()
        .find(|field| field.name() == "embedding")
        .expect("embedding field present in the compiled bundle");
    assert_eq!(embedding.value_type().tag(), ValueTypeTag::Vector);
    assert_eq!(
        embedding
            .value_type()
            .vector_dimension()
            .map(|dimension| dimension.get()),
        Some(128)
    );
}

/// The encoded bundle MUST round-trip through decode with the vector
/// dimension intact. Reds if the encoder drops the dimension payload or the
/// decoder loses its VECTOR arm again (M2).
#[test]
fn vector_field_bundle_round_trips_with_dimension_intact() {
    let bundle = compile_contract_source(&vector_contract(1536)).expect("compiles");
    let decoded = ContractBundle::decode(bundle.canonical_bytes())
        .expect("a vector-bearing bundle must decode");
    assert_eq!(decoded.bundle_hash(), bundle.bundle_hash());
    let entity = &decoded.schema().entities()[0];
    let embedding = entity
        .record()
        .fields()
        .iter()
        .find(|field| field.name() == "embedding")
        .expect("embedding survives decode");
    assert_eq!(
        embedding
            .value_type()
            .vector_dimension()
            .map(|dimension| dimension.get()),
        Some(1536)
    );
}

/// Contracts that differ only in vector dimension MUST have distinct
/// canonical bytes and distinct bundle hashes: the dimension is part of the
/// contract's durable identity (M2's collision consequence).
///
/// De-confounded (N1): the two sources necessarily differ as text, and
/// `source_hash` is written into the bundle, so a bare byte/hash inequality
/// proves NOTHING about the encoder — the previous form of this test stayed
/// green with the dimension entirely absent from the encoding. The
/// non-confounded instrument is decode: each bundle's own canonical bytes
/// must carry its dimension back out, and only then is the hash inequality
/// evidence about the encoding rather than about the source text.
#[test]
fn vector_dimension_is_part_of_the_bundle_identity() {
    let bundle_128 = compile_contract_source(&vector_contract(128)).expect("compiles at 128");
    let bundle_1536 = compile_contract_source(&vector_contract(1536)).expect("compiles at 1536");

    let decoded_dimension = |bundle: &ContractBundle| {
        ContractBundle::decode(bundle.canonical_bytes())
            .expect("bundle decodes")
            .schema()
            .entities()[0]
            .record()
            .fields()
            .iter()
            .find(|field| field.name() == "embedding")
            .expect("embedding present after decode")
            .value_type()
            .vector_dimension()
            .map(|dimension| dimension.get())
    };
    assert_eq!(
        decoded_dimension(&bundle_128),
        Some(128),
        "the 128 bundle's canonical bytes must carry dimension 128"
    );
    assert_eq!(
        decoded_dimension(&bundle_1536),
        Some(1536),
        "the 1536 bundle's canonical bytes must carry dimension 1536"
    );
    assert_ne!(
        bundle_128.bundle_hash(),
        bundle_1536.bundle_hash(),
        "vector<128> and vector<1536> must not share a content address"
    );
}

/// The declared metric, source fields, and staleness SLO reach the compiled
/// artifact and survive encode/decode (S8 — previously parsed, validated,
/// and discarded; only the dimension survived).
#[test]
fn vector_search_configuration_reaches_the_bundle_and_round_trips() {
    let bundle = compile_contract_source(&vector_contract(128)).expect("compiles");
    let specs = bundle.schema().vector_field_specs();
    assert_eq!(specs.len(), 1, "one vector field spec must be carried");
    let spec = &specs[0];
    assert_eq!(spec.metric(), riffdb_types::DistanceMetric::Cosine);
    assert_eq!(spec.stale_entity_count_threshold(), 60);
    let entity = &bundle.schema().entities()[0];
    let source_names: Vec<&str> = spec
        .source_fields()
        .iter()
        .map(|field_id| {
            entity
                .record()
                .field(*field_id)
                .expect("source field resolves")
                .name()
        })
        .collect();
    // Source fields ride in canonical field-ID order.
    let mut sorted = source_names.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, ["body", "title"]);

    let decoded = ContractBundle::decode(bundle.canonical_bytes()).expect("decodes");
    assert_eq!(
        decoded.schema().vector_field_specs(),
        bundle.schema().vector_field_specs(),
        "the search configuration must survive the durable round trip"
    );
}

/// Rebuilds `bundle` around `schema`, holding every other constructor input
/// — including the source hash — exactly fixed.
fn rebundle_with_schema(
    bundle: &ContractBundle,
    schema: riffdb_contract_ir::SchemaIr,
) -> ContractBundle {
    ContractBundle::new_with_workflows_and_row_policies(
        bundle.compiler_version(),
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.parent(),
        bundle.source_hash(),
        bundle.ledger().clone(),
        schema,
        bundle.workflows().workflows().to_vec(),
        bundle.row_policies().clone(),
        bundle.commands().to_vec(),
        bundle.projections().to_vec(),
        bundle.schema_artifacts().to_vec(),
        bundle.mcp_command_names().clone(),
        bundle.compatibility().clone(),
    )
    .expect("rebundled")
}

/// Contracts that differ only in their vector search configuration have
/// distinct bundle identities: the metric and the staleness SLO are part of
/// the durable contract.
///
/// De-confounded (N1): ONE source is compiled ONCE, and the comparison
/// bundle is rebuilt from the same constructor inputs with only the schema's
/// `VectorFieldSpecV1` changed — the source hash is asserted identical, so
/// nothing but the configuration reaching the canonical encoding can make
/// these bytes differ. (Compiling two different source texts here would let
/// `source_hash` alone satisfy every assertion, which is exactly how the
/// previous form of this test stayed green with the whole spec section
/// deleted from the encoder.)
#[test]
fn distance_metric_and_slo_are_part_of_the_bundle_identity() {
    let bundle = compile_contract_source(&vector_contract(128)).expect("compiles");
    let spec = bundle.schema().vector_field_specs()[0].clone();
    assert_eq!(spec.metric(), riffdb_types::DistanceMetric::Cosine);

    // Metric changed; dimension, source fields, SLO, and SOURCE identical.
    let euclidean_spec = riffdb_contract_ir::VectorFieldSpecV1::new(
        spec.entity(),
        spec.field(),
        riffdb_types::DistanceMetric::Euclidean,
        spec.source_fields().to_vec(),
        spec.stale_entity_count_threshold(),
    )
    .expect("metric-changed spec");
    let metric_changed = rebundle_with_schema(
        &bundle,
        bundle
            .schema()
            .clone()
            .with_vector_field_specs(vec![euclidean_spec])
            .expect("schema with changed metric"),
    );
    assert_eq!(
        bundle.source_hash(),
        metric_changed.source_hash(),
        "the source-hash confound is held fixed"
    );
    assert_ne!(
        bundle.canonical_bytes(),
        metric_changed.canonical_bytes(),
        "the metric must reach the canonical bundle bytes"
    );
    assert_ne!(
        bundle.bundle_hash(),
        metric_changed.bundle_hash(),
        "cosine and euclidean configurations must not share a content address"
    );

    // Staleness SLO changed; everything else (including source) identical.
    let slo_spec = riffdb_contract_ir::VectorFieldSpecV1::new(
        spec.entity(),
        spec.field(),
        spec.metric(),
        spec.source_fields().to_vec(),
        spec.stale_entity_count_threshold() + 60,
    )
    .expect("slo-changed spec");
    let slo_changed = rebundle_with_schema(
        &bundle,
        bundle
            .schema()
            .clone()
            .with_vector_field_specs(vec![slo_spec])
            .expect("schema with changed SLO"),
    );
    assert_eq!(bundle.source_hash(), slo_changed.source_hash());
    assert_ne!(
        bundle.canonical_bytes(),
        slo_changed.canonical_bytes(),
        "the staleness SLO must reach the canonical bundle bytes"
    );
    assert_ne!(bundle.bundle_hash(), slo_changed.bundle_hash());
}

fn revision_contract(version: u32, model_version: u32) -> String {
    format!(
        r#"
contract Docs version {version} {{
  entity Document {{
    key (org_id: uuid, doc_id: uuid)
    field title: string<256>
    vector_field embedding(4, cosine, (title), staleness_slo 60, model "embed", current_version "r{model_version}", replay_age_seconds 86400, replay_bytes 1048576, replay_backlog 1000)
  }}
}}
"#
    )
}

fn bound_of(
    error: &riffdb_contract_compiler::CompilationError,
    source: &str,
) -> (String, &'static str, usize, usize) {
    let diagnostic = &error.semantic().expect("semantic diagnostic").as_slice()[0];
    assert_eq!(diagnostic.code().as_str(), "RDB-C020");
    let bound = diagnostic.bound().expect("a bound observation");
    let span = diagnostic.primary_span();
    (
        source[span.start() as usize..span.end() as usize].to_owned(),
        bound.resource().as_str(),
        bound.actual(),
        bound.maximum(),
    )
}

/// ADR-0039 Amendment 3 item 5: one vector field declares at most 32 model
/// revisions over its lineage. Thirty-two successive revisions compile over
/// the whole history; the 33rd is refused at the vector field declaration,
/// although the predecessor-only offline check accepts it.
// req: VEC-012
#[test]
fn a_thirty_third_model_revision_is_refused_at_activation() {
    let mut lineage = vec![compile_contract_source(&revision_contract(1, 1)).expect("genesis")];
    for revision in 2..=32 {
        let parent = lineage.last().expect("parent").clone();
        let history: Vec<&ContractBundle> = lineage.iter().collect();
        lineage.push(
            compile_contract_successor_over_history(
                &revision_contract(revision, revision),
                &parent,
                &history,
            )
            .expect("revisions up to 32 compile"),
        );
    }
    let source = revision_contract(33, 33);
    let parent = lineage.last().expect("parent");
    compile_contract_successor(&source, parent)
        .expect("the predecessor-only offline check sees two revisions");
    let history: Vec<&ContractBundle> = lineage.iter().collect();
    let error = compile_contract_successor_over_history(&source, parent, &history)
        .expect_err("a 33rd revision over the lineage is refused");
    let (spanned, resource, actual, maximum) = bound_of(&error, &source);
    assert!(
        spanned.starts_with("vector_field embedding(4, cosine"),
        "the vector field declaration owns the span: {spanned}"
    );
    assert_eq!(
        (resource, actual, maximum),
        ("vector_model_revisions", 33, 32)
    );
    // Re-declaring an earlier revision adds none.
    compile_contract_successor_over_history(&revision_contract(33, 7), parent, &history)
        .expect("a re-declared revision counts once");
}

fn pair_contract(entities: usize, fields_per_entity: usize) -> String {
    let mut source = String::from("\ncontract Wide version 1 {\n");
    for entity in 0..entities {
        source.push_str(&format!(
            "  entity E{entity} {{\n    key (org_id: uuid, id: uuid)\n    field title: string<64>\n"
        ));
        for field in 0..fields_per_entity {
            source.push_str(&format!(
                "    vector_field v{field}(4, cosine, (title), staleness_slo 60, model \"embed\", current_version \"r1\", replay_age_seconds 86400, replay_bytes 1048576, replay_backlog 1000)\n"
            ));
        }
        source.push_str("  }\n");
    }
    source.push_str("}\n");
    source
}

/// ADR-0039 Amendment 3 item 5: one lineage declares at most 256 (entity
/// type, vector field) production pairs; the 257th is refused at its
/// declaration, by the offline compiler and at deploy alike.
// req: VEC-012
#[test]
fn a_two_hundred_fifty_seventh_vector_field_pair_is_refused_at_activation() {
    compile_contract_source(&pair_contract(8, 32)).expect("256 pairs compile");
    let source = pair_contract(9, 29);
    let error = compile_contract_source(&source).expect_err("a 257th pair is refused");
    let (spanned, resource, actual, maximum) = bound_of(&error, &source);
    assert!(
        spanned.starts_with("vector_field v24(4, cosine"),
        "the 257th declaration owns the span: {spanned}"
    );
    assert_eq!(
        (resource, actual, maximum),
        ("vector_production_fields", 257, 256)
    );
}

/// ADR-0039 Amendment 3 item 5: a model identity or version over 128 bytes
/// is refused at its literal; 128 bytes compile.
// req: VEC-002
#[test]
fn an_overlong_model_name_is_refused_as_invalid() {
    let longest = "m".repeat(128);
    compile_contract_source(&production_vector_contract(&longest, "v1", 1, 1, 1))
        .expect("a 128-byte model identity compiles");
    compile_contract_source(&production_vector_contract("model", &longest, 1, 1, 1))
        .expect("a 128-byte model version compiles");
    let overlong = "m".repeat(129);
    for source in [
        production_vector_contract(&overlong, "v1", 1, 1, 1),
        production_vector_contract("model", &overlong, 1, 1, 1),
    ] {
        let error = compile_contract_source(&source).expect_err("129 bytes is refused");
        let (spanned, resource, actual, maximum) = bound_of(&error, &source);
        assert_eq!(spanned, format!("\"{overlong}\""));
        assert_eq!((resource, actual, maximum), ("value_bytes", 129, 128));
    }
}

/// ADR-0039 Amendment 3 item 5: an embedding command's model inputs declared
/// wider than the 128-byte model bound fail to compile.
// req: VEC-002
#[test]
fn a_model_input_wider_than_the_model_bound_fails_to_compile() {
    let narrow = embedding_command_contract(
        "embed doc.embedding = embedding from (submitted_model, submitted_version)",
        true,
    );
    compile_contract_source(&narrow).expect("string<128> model inputs compile");
    let wide = narrow.replace(
        "input submitted_model: string<128>",
        "input submitted_model: string<129>",
    );
    let error = compile_contract_source(&wide).expect_err("a wider model input is refused");
    let diagnostic = &error.semantic().expect("semantic diagnostic").as_slice()[0];
    let span = diagnostic.primary_span();
    assert_eq!(
        &wide[span.start() as usize..span.end() as usize],
        "submitted_model"
    );
}

#[test]
// req: VEC-001, VEC-004
fn vector_staleness_limits_round_trip_independently() {
    for source in [
        vector_contract(128),
        production_vector_contract("embed", "v1", 60, 1024, 100),
    ] {
        let original = compile_contract_source(&source).unwrap();
        for limits in [
            "staleness_max_lag_commits 0",
            "staleness_max_age_ms 500",
            "staleness_max_lag_commits 5, staleness_max_age_ms 500",
        ] {
            let amended =
                source.replace("staleness_slo 60", &format!("staleness_slo 60, {limits}"));
            let bundle = compile_contract_source(&amended).expect("vector limits compile");
            assert_ne!(bundle.bundle_hash(), original.bundle_hash());
            let decoded = ContractBundle::decode(bundle.canonical_bytes()).unwrap();
            assert_eq!(
                decoded.schema().vector_field_specs(),
                bundle.schema().vector_field_specs()
            );
            assert_ne!(
                decoded.schema().vector_field_specs(),
                original.schema().vector_field_specs()
            );
        }
    }
}

#[test]
// req: VEC-001
fn vector_limits_refuse_overflow_and_duplicate_clauses_at_source() {
    for keyword in ["staleness_max_lag_commits", "staleness_max_age_ms"] {
        let too_large = "18446744073709551616";
        let source = vector_contract(128).replace(
            "staleness_slo 60",
            &format!("staleness_slo 60, {keyword} {too_large}"),
        );
        let error = compile_contract_source(&source).unwrap_err();
        let diagnostic = &error.semantic().unwrap().as_slice()[0];
        assert_eq!(diagnostic.code().as_str(), "RDB-C020");
        let span = diagnostic.primary_span();
        assert_eq!(
            &source[span.start() as usize..span.end() as usize],
            too_large
        );
        let duplicate = source.replace(too_large, &format!("3, {keyword} 4"));
        let error = compile_contract_source(&duplicate).unwrap_err();
        let diagnostic = &error.syntax().unwrap().as_slice()[0];
        assert_eq!(
            diagnostic.code(),
            riffdb_contract_syntax::SyntaxDiagnosticCode::InvalidToken
        );
        let start = duplicate.rfind(keyword).unwrap();
        assert_eq!(diagnostic.span().start() as usize, start);
        assert_eq!(diagnostic.span().end() as usize, start + keyword.len());
    }
}
