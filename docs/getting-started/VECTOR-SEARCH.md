# Vector Search

RiffDB vector search is a named, bounded RiffQL read over authoritative
application-supplied embeddings. The application computes embeddings; RiffDB
validates and stores them through compiled commands, tracks when they become
stale, and maintains a derived per-organization search projection.

The application never selects an index implementation. A contract may declare
an approximate-search threshold and recall floor; RiffDB then uses exact search
for small admitted partitions. Above the threshold it can reuse a matching
first-party HNSW graph; a cold or unavailable graph falls back to exact search.

The scan ceiling also bounds materialization of the organization’s merged
candidate rows, before policy admission and distance calculations. Oversized
partitions return a typed scan-budget refusal. Scalar range filters exclude
null cells; null does not satisfy an upper-bound comparison.

## Declare the vector field

```riff
entity Document {
    key (organization_id: uuid, document_id: uuid)
    field title: string<256>
    field body: string<4096>
    vector_field embedding(1536, cosine, (title, body), staleness_slo 60,
        model "text-embedding-v1", current_version "2026-08-21",
        replay_age_seconds 86400, replay_bytes 1073741824,
        replay_backlog 100000,
        ann_threshold 256, recall_target_bps 9500)
}
```

`ann_threshold` and `recall_target_bps` are an atomic pair. In this example,
search is exact at 256 or fewer admitted rows in the requested organization and
may use a matching warm graph above 256. Cold queries remain exact while a
bounded background build may prepare reuse. The declared 9,500 basis points means
recall@K must be at least 0.95 against exact search at the same frontier. Query
text and parameters cannot lower that target or force a tier.

The source fields `(title, body)` declare what makes the embedding stale. The
model identity and current version are also contract facts; a caller cannot
write a differently identified embedding and claim it is current.

## Write embeddings through a command

```riff
command SetDocumentEmbedding {
    input request_id: string<128>
    input organization_id: uuid
    input document_id: uuid
    input embedding: vector<1536>
    input submitted_model: string<128>
    input submitted_version: string<128>

    idempotency_key request_id
    mutate Document(organization_id, document_id) as document else Missing {}
    embed document.embedding = embedding
        from (submitted_model, submitted_version)
    return Embedded { document: document }
}
```

The `embed` effect commits the vector and its model/version/write-sequence
evidence atomically with the command outcome, provenance, and idempotency
record. Model identity and model version strings are bounded at 128 bytes each
(`string<128>`), each contract declares at most 256 `(entity, vector_field)`
pairs, and each vector field may declare at most 32 distinct model revisions
over an application's activated lineage (enforced against the predecessor in
offline `.riffm` checks as `RDB-M109` and across the full activated history at
deploy). Generated clients provide a field-specific constructor using the
contract-sealed model identity and version. Generic `set` cannot mutate a
vector field.

Generated Go and Python clients preserve the exact contract strings for model
identity and version, including Unicode and escaped characters.

Changing a declared source field without a later embedding command makes that
row stale. Generated clients expose bounded symbolic stale-row and model-version
inspection when the application role declares the corresponding authority.

## Read through a named RiffQL operation

```riffql
query SimilarDocuments(
    $organization_id: Document.organization_id,
    $query_vector: Document.embedding,
    $k: Limit<499>,
) {
    source projected Document.embedding
    freshness causal inherit_session_commit true max_wait_ms 500

    many documents from Document
        where organization_id == $organization_id
        nearest(embedding, $query_vector, $k)

    return Found {
        documents: documents {
            document_id
            title
        }
    }
    outcomes Found
}
```

The organization equality is mandatory, K is positive and compiler-bounded,
and the source must name the same vector field used by `nearest`. Row policy is
applied on every query to the complete candidate set before vector validation,
graph lookup or construction, scoring, ranking, or K selection. Another organization and a
policy-denied row cannot shape graph statistics or results.

`freshness causal` is the normal read-after-write choice. `available` permits a
currently published frontier, while duration-bounded freshness uses trusted
commit timestamps. Every successful projected response reports its frontier.

Each freshness class waits only for its own condition, on the primary as on a
follower. A causal read is served once the published frontier reaches the
supplied commit token, even while other writes, including other
organizations', keep the storage head ahead of it. An admission-head read
waits for the head captured when the read began, and `available` reports the
published frontier with no lag refusal. A causal read waits at most its
declared `max_wait_ms` (an admission-head read at most 250 ms), never past the
request deadline, and then returns `RDB-PROJECTION-0103`.

A response ranks every row with its vector at the reported frontier. A row
whose embedding was rewritten after that frontier is left out of that one
answer until the projection reaches the rewrite, because its vector at the
frontier is not the one whose model was checked. To see a re-embedded row,
pass the token of the commit that wrote it.

## Correct typed failures

- `RDB-QP002` means the query lacks a provable single partition. Add the
  declared organization equality; do not fetch broadly and filter in the app.
- `RDB-PROJECTION-0104` means the named query lacks the exact compiler-owned
  `source projected Entity.vector_field` identity. Refresh and deploy the
  query module rather than selecting a storage index manually.
- `RDB-PROJECTION-0103` means no published generation satisfied the declared
  freshness floor within the declared wait. Retry according to the typed
  outcome; do not silently weaken freshness.
- `RDB-QUERY-0102` on a nearest read means the organization holds more
  candidate rows than the nearest scan ceiling admits. It is returned at once
  and is not a freshness condition, so waiting or retrying does not help.
- A vector dimension or model/version mismatch is an input error naming the
  symbolic field or input path. Regenerate or use the field-specific generated
  constructor; do not encode vectors as bytes.
- A source that is still building, on its first demand or after a rebuild,
  returns `RDB-PROJECTION-0103` with `retry` / `retry_later` guidance until a
  complete checkpoint is published; first-party clients retry it within the
  query's `maximum_attempts`. A degraded or detached source stays
  `RDB-QUERY-0102`. RiffDB never serves a partial graph or an old generation as
  if it were current.

## Bounds, joins, and hybrid search

Production nearest reads admit at most 500 rows from one organization when
`ann_threshold` is omitted, or up to 1,048,576 rows per organization (16 shards
of up to 65,536 rows each via `PartitionedHnswIndex`) when `ann_threshold` and
`recall_target_bps` are declared. Search is exact at or below `ann_threshold`;
above it, both primary and follower providers can reuse warm in-memory HNSW
graphs for an unchanged admitted population at the same generation and
frontier, falling back to exact search while a graph is cold. A query that can
continue on a cursor (every continuation page, and every first page whose K is
below its declared maximum) always searches exactly, so a graph that warms or
is evicted between pages never skips or repeats a row. Model, policy, or
capability changes cannot reuse a mismatched graph. Graphs reopen cold and are
not part of backup identity.

For a bounded read, add `staleness_max_lag_commits 4, staleness_max_age_ms 500`
after `staleness_slo 60` to require both limits. The age check uses trusted
commit timestamps. The count threshold still governs stale-entity health.
Available and causal reads retain their own freshness rules.

A freshly deployed contract with a vector field and no vector entity reports
the `vector_staleness` health component `healthy` once the `projection`
component is also healthy (it reports `degraded` while `projection` is not):
zero entities means zero stale entities, so `riffdb application deploy
--provision-role` is not refused for it. The first vector write records the authoritative summary; a missing,
malformed or inconsistent summary after that reports `unavailable`.
Projected-vector queries also support opaque `CursorToken` continuations pinned
to the initial page's snapshot frontier, bounded post-`nearest` inner joins
against related entities in the same organization, and deterministic fixed-point
Reciprocal Rank Fusion (`hybrid_rrf_v1`) combining vector `nearest` and
`riff_bm25_v1` tokenized text rankings at a single verified snapshot epoch.

For the full declarations and query grammar, see
[Contract Authoring](../contracts/AUTHORING.md) and
[RiffQL](../riffql/LANGUAGE.md#nearest-neighbor-bindings).
