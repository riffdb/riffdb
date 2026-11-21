//! The nearest-graph cache reserves at least what a graph measurably
//! allocates, observed through the public query path: a declared-threshold
//! query offers its admitted population, the cache builds the graph, and the
//! ready graph's measured buffer capacities stay within its reservation.

use riffdb_columnar::{
    ColumnarProjectionDefinition, ColumnarSnapshot, LiveRow, MAX_HNSW_SHARD_ROWS, NearestCandidate,
    NearestCandidateAdmission, NearestGraphCache, NearestQueryRequest, NearestSearchKind, OrgKey,
    PrimaryKeyBytes, QueryBudget, RegisteredDefinition, nearest_query_snapshot_with_cache,
};
use riffdb_contract_compiler::compile_contract_source;
use riffdb_types::{
    CanonicalValue, CanonicalVector, DistanceMetric, EntityKeyBuilder, EntityTypeId, EntityVersion,
    FieldId,
};

const CONTRACT: &str = r#"
contract AnnDocs version 1 {
  entity Document {
    key (org_id: uuid, doc_id: uuid)
    field title: string<64>
    vector_field embedding(3, euclidean, (title), staleness_slo 60, ann_threshold 1, recall_target_bps 9500)
  }
  aggregate Documents {
    root Document
    partition_by org_id
    conflict_key (org_id, doc_id)
  }
}
"#;

const ORG: [u8; 16] = [7; 16];

struct AdmitAll;

impl NearestCandidateAdmission for AdmitAll {
    type Error = std::convert::Infallible;

    fn admit(&mut self, _candidate: NearestCandidate<'_>) -> Result<bool, Self::Error> {
        Ok(true)
    }
}

struct Fixture {
    definition: RegisteredDefinition,
    entity: EntityTypeId,
    vector_field: FieldId,
}

impl Fixture {
    fn new() -> Self {
        let bundle = compile_contract_source(CONTRACT).expect("contract");
        let entity = &bundle.schema().entities()[0];
        let field = |name: &str| {
            entity
                .record()
                .fields()
                .iter()
                .find(|field| field.name() == name)
                .expect("field")
                .id()
        };
        let definition = RegisteredDefinition::register(
            ColumnarProjectionDefinition {
                name: "document_vectors".into(),
                entity_name: "Document".into(),
                projected_fields: vec![field("title"), field("embedding")],
                org_scope_field: field("org_id"),
            },
            &bundle,
        )
        .expect("register");
        Self {
            definition,
            entity: entity.id(),
            vector_field: field("embedding"),
        }
    }

    /// One organization holding `rows` documents with deterministic vectors.
    fn snapshot(&self, rows: usize) -> ColumnarSnapshot {
        let mut seed = 0x2545_f491_4f6c_dd1d_u64 ^ rows as u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 40) as f32 / 16_777_216.0 + 0.001
        };
        let mut snapshot = ColumnarSnapshot::empty();
        let org = OrgKey::from_value(&CanonicalValue::Uuid(ORG)).expect("org key");
        let delta = snapshot.delta.entry(org).or_default();
        for ordinal in 0..rows as u64 {
            let mut document = [0_u8; 16];
            document[8..].copy_from_slice(&ordinal.to_be_bytes());
            let mut key = EntityKeyBuilder::new(self.entity);
            key.push_uuid(&ORG).expect("org");
            key.push_uuid(&document).expect("document");
            delta.insert(
                PrimaryKeyBytes::from_entity_key_bytes(
                    key.finish().expect("key").as_bytes().to_vec(),
                ),
                LiveRow {
                    entity_version: EntityVersion::first(),
                    cells: vec![
                        CanonicalValue::string("public").expect("title"),
                        CanonicalValue::Vector(
                            CanonicalVector::new(vec![next(), next(), next()]).expect("vector"),
                        ),
                    ],
                },
            );
        }
        snapshot
    }

    fn request(&self, rows: usize) -> NearestQueryRequest {
        NearestQueryRequest {
            org_scope: CanonicalValue::Uuid(ORG),
            vector_field: self.vector_field,
            query_vector: CanonicalVector::new(vec![0.5, 0.5, 0.5]).expect("probe"),
            k: 1,
            metric: DistanceMetric::Euclidean,
            predicates: Vec::new(),
            budget: QueryBudget {
                max_scanned_rows: rows,
                ..QueryBudget::default()
            },
        }
    }
}

/// Offers one population through the public query path, waits for its graph,
/// and checks the ready graph's measured bytes against its reservation.
fn assert_reservation_bounds_measured_bytes(fixture: &Fixture, rows: usize, shards: usize) {
    let snapshot = fixture.snapshot(rows);
    let request = fixture.request(rows);
    // A cache per population: its only ready graph is the one under test.
    let cache = NearestGraphCache::new();
    let context = b"ann-reservation";

    let cold = nearest_query_snapshot_with_cache(
        &fixture.definition,
        &snapshot,
        &request,
        &mut AdmitAll,
        Some((&cache, context)),
    )
    .expect("cold query");
    assert_eq!(cold.search_kind, NearestSearchKind::Exact, "{rows} rows");
    cache.wait_for_idle();

    let memory = cache.ready_graph_memory();
    assert_eq!(memory.len(), 1, "{rows} rows: one ready graph");
    let graph = memory[0];
    assert_eq!(graph.rows, rows);
    assert_eq!(graph.shards, shards, "{rows} rows");
    assert!(
        graph.measured_bytes <= graph.reserved_bytes,
        "{rows} rows: measured {} B exceeds the {} B reservation",
        graph.measured_bytes,
        graph.reserved_bytes
    );
    // The reservation is a bound, not a blanket: it stays within a small
    // factor of what the graph really holds.
    assert!(
        graph.reserved_bytes <= graph.measured_bytes * 4 + 512 * 1024,
        "{rows} rows: the {} B reservation is far above the measured {} B",
        graph.reserved_bytes,
        graph.measured_bytes
    );

    // The measured graph is the one the public path serves.
    let warm = nearest_query_snapshot_with_cache(
        &fixture.definition,
        &snapshot,
        &request,
        &mut AdmitAll,
        Some((&cache, context)),
    )
    .expect("warm query");
    assert_eq!(
        warm.search_kind,
        NearestSearchKind::Approximate,
        "{rows} rows"
    );
    assert_eq!(warm.ann_stats.map(|stats| stats.node_count), Some(rows));
}

#[test]
fn reservation_bounds_measured_graph_bytes_for_single_shard_populations() {
    let fixture = Fixture::new();
    // Sizes straddle the first saturated neighbour lists and the large-shard
    // construction threshold.
    for rows in [2_usize, 17, 18, 500, 501, 2_048, 2_049, 6_000] {
        assert_reservation_bounds_measured_bytes(&fixture, rows, 1);
    }
}

/// The split-shard population is the slow case in a debug build, so it runs
/// alone and exactly once in the workspace.
#[test]
fn reservation_bounds_measured_graph_bytes_across_the_shard_split() {
    let fixture = Fixture::new();
    assert_reservation_bounds_measured_bytes(&fixture, MAX_HNSW_SHARD_ROWS + 464, 2);
}
