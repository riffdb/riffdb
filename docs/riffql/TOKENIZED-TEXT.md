# Tokenized text search

RiffDB tokenized search is a finite family of compiled named queries over a
declared `text_index`. It is separate from exact-text `starts_with`,
`ends_with`, and `contains`: tokenized search matches analyzed terms, while
exact text compares the stored value's bytes.

## Declare the index

One entity declaration names the indexed fields, their positive integer
weights, one analyzer, provider lifecycle bounds, and query budgets:

```riff
text_index search(
  (title weight 4, body weight 1),
  analyzer standard_v1,
  staleness_slo 60,
  replay_age_seconds 86400,
  replay_bytes 1073741824,
  replay_backlog 100000,
  result boolean_v1,
  max_terms 16,
  max_candidates 10000,
  max_results 1000
)
```

`keyword_v1` preserves the complete value as one term. It is intended for tags,
identifiers, and enum-like strings. `standard_v1` applies Unicode 17 word
segmentation and then the pinned Unicode fold. `english_stem_v1` applies Unicode
17 word segmentation, the pinned Unicode fold, and a deterministic pure-Rust
Porter2 English stemmer so inflected forms (`connecting`, `connected`,
`connections`) map to a shared stem (`connect`). Analyzer identity and field
weights are part of the contract and provider identity; changing either rebuilds
the derived index.

For corrected Porter2 stemming, declare `analyzer english_stem_v2` in the
contract. This version fixes word regions before suffix removal, distinguishes
consonantal `y`, and handles conditional suffixes. For example, `analogies`
and `rapidly` produce `analog` and `rapid`. The original
`english_stem_v1` preserves `analogi` and `rapidli` for existing indexes.
Upgrade readers first, deploy the revised contract and wait for the new
index to rebuild. Start a new query after switching versions. Checkpoints
and cursors from the other version cannot be reused.

The three query budgets are whole-operation ceilings. An empty analyzed query,
too many terms, too many candidates, or too many results returns a typed
refusal. RiffDB never truncates an oversized match set and never falls back to
an entity scan.

A cursor-paginated `matching(...)` query can omit an offset parameter.
RiffDB uses zero offset when the query has no offset binding.

## Compile a named operation

RiffQL V10 has exactly four match shapes. The source chooses the index, shape,
and—only for proximity—the positive distance:

```riffql
query search_docs(
    $org: Document.organization_id,
    $query: Document.title,
    $limit: Limit<20>,
    $cursor: Cursor,
) {
    many docs from Document where docs.organization_id == $org
        matching(search, conjunction, $query, riff_bm25_v1)
        order by docs.doc_id asc
        take $limit after $cursor
    return { doc_id: docs.doc_id title: docs.title }
}
```

Replace `conjunction` with `disjunction`, `phrase`, or `proximity, 5` to compile
the other shapes. Conjunction requires every analyzed term. Disjunction requires
at least one. Phrase requires consecutive positions in one indexed field.
Proximity requires the terms in order in one indexed field, with each adjacent
distance no greater than the compiled bound. Repeated intermediate terms are
considered at every reachable position: an earlier occurrence cannot hide a
later occurrence that completes the match.

Omitting `riff_bm25_v1` gives Boolean execution and canonical entity-key order.
Adding it selects the only ranked order. Applications cannot submit a field,
analyzer, shape, distance, weight, score function, boost, tie-breaker, provider,
budget, cost hint, scan, or fallback at runtime. Generated Rust, Go,
TypeScript, Python, gRPC, CLI, and MCP operations expose only the query's typed
values and the ordinary opaque cursor/options carriage. Scores are not public
result fields.

## Deterministic ranking

Ranking never changes membership. It orders the exact Boolean match set over
the caller's complete authorized corpus at one admission-head-fenced snapshot.
Unauthorized rows contribute to neither results nor document-frequency and
field-length statistics.

`riff_bm25_v1` uses checked unsigned integer arithmetic and scale
`S = 1,000,000`. For authorized document count `N`, term document frequency
`df`, term frequency `tf`, document field length `dl`, total authorized token
length `L` for the field, and its contract weight:

```text
idf_scaled = floor(S * (N - df + 1) / (df + 1))
denominator = tf*S*L + 1200*(250*L + 750*dl*N)
tf_scaled = floor(S * tf * 2200 * 1000 * L / denominator)
term_contribution = floor(weight * idf_scaled * tf_scaled / S)
score = checked_sum(term_contribution)
```

Every division rounds toward zero. Equal scores use canonical entity-key bytes
ascending. Arithmetic that cannot fit the frozen checked representation is a
typed whole-result refusal, not saturation.

## Freshness, rebuilds, and cursors

The production request path uses only a ready, policy-aligned posting segment.
A background worker builds and checkpoints it from one bounded authoritative
snapshot. Initial build, rebuild, capacity exhaustion, stale state, corruption,
and an unavailable epoch are typed provider lifecycle outcomes. There is no
request-time authoritative scan or stale-generation fallback.

A ranked first page captures admission-head consistency and binds its causal
floor, provider epoch and generation, authorized statistics identity, immutable
plan, invariant parameters, current capability identity and revision, history
incarnation, total order, and result ceiling to the opaque cursor. Continuations
reuse that snapshot and never recapture statistics. The production server keeps
eight epochs in each registered query shape's discovery ring. A live ranked
cursor additionally retains its actual immutable epoch, even after that epoch
leaves the ring. Its native state stays charged until the cursor and any
captured requests release their references. Cursor expiry, replacement, and
cancellation release only their own references. If the bound epoch becomes
unavailable—or the cursor expires, authority changes, or history is restored—
the continuation fails typed rather than rescoring against newer data.

Boolean results do not expose a tokenized continuation. They use the compiled
bounded numeric offset and canonical entity-key order; separate requests do not
freeze the corpus across writes. Ranked pages use the ordinary generated cursor
option and may request a different valid page size without changing the frozen
operation identity.

## Fuzzy matching, snippets, and hybrid fusion

To declare a typo-tolerant search query with UTF-8 highlighted snippets and
hybrid Reciprocal Rank Fusion (`hybrid_rrf_snippets_v1` or `hybrid_rrf_v1`) over
a `text_index` and an entity `vector<D>` field:

```riffql
query SearchDocumentsHybrid(
    $org_id: Document.org_id,
    $query: Document.title,
    $query_vec: Document.embedding,
    $limit: Limit<499> = 20,
    $offset: u64 = 0
) {
    many documents from Document
        where org_id == $org_id
        matching(search, fuzzy, 1, $query, hybrid_rrf_snippets_v1(embedding, $query_vec))
        order by doc_id asc
        take $limit offset $offset

    return Found {
        documents: documents {
            doc_id
            title
            body
        }
    }

    outcomes Found
}
```

Use `riff_bm25_snippets_v1` in place of
`hybrid_rrf_snippets_v1(embedding, $query_vec)` for BM25 ranking with
highlighted snippets without a vector leg, or `riff_bm25_v1` / `hybrid_rrf_v1`
when raw stored field strings are preferred over snippet-highlighted strings.

The generated application clients expose the compiled operation as a typed call
with no runtime scoring knobs or query-string DSL:

```rust,ignore
// Generated Rust application client call
let response = client
    .search_documents_hybrid(SearchDocumentsHybridInput {
        org_id,
        query: DocumentTitle::try_from("distributed postgre")?,
        query_vec: DocumentEmbedding::try_from(vec![0.92, 0.14, -0.08, 0.31])?,
        limit: Some(SearchDocumentsHybridLimit::try_from(20)?),
        offset: Some(0),
    })
    .await?;
```

```typescript
// Generated TypeScript application client call
const response = await client.searchDocumentsHybrid({
  orgId,
  query: "distributed postgre",
  queryVec: [0.92, 0.14, -0.08, 0.31],
  limit: 20,
});
```

When bounded fuzzy term expansion (`fuzzy, 1` or `fuzzy, 2`) is compiled, RiffDB
selects up to 64 distinct terms per query token across all indexed fields
in the partition. Terms sort by edit distance and then by UTF-8 bytes.
A term present in several fields consumes one slot. Tokens shorter than three
Unicode scalars require an exact match. The distance calculation examines only
the diagonals within the edit bound. BM25 contributions use fixed-point basis
points (`10,000` / 100% at distance 0, `7,500` / 75% at distance 1, and `5,000`
/ 50% at distance 2; `ADR-0339`). When `riff_bm25_snippets_v1` or
`hybrid_rrf_snippets_v1` is selected, indexed text fields in the returned page
are formatted as UTF-8 codepoint-bounded snippets (`extract_snippet_v1`, up to
64 codepoints and 512 bytes) with `<<...>>` markers around matched terms. When
`hybrid_rrf_v1` or `hybrid_rrf_snippets_v1` is selected, the vector leg ranks
using the contract-declared distance metric (`cosine`, `euclidean`, or
`dot_product`) for the named vector field.
Both hybrid forms assign one-based ranks within the admitted text matches.
Each leg contributes `5,000 × floor(1,000,000 / (60 + rank))`. The combined
score sorts descending, with ties broken by ascending canonical primary key.
Both legs use the same provider snapshot.

Ranked execution computes each distinct query term's document frequency and
each field's corpus length once for the captured provider snapshot. Scores and
statistics identity share those values. Repeated query terms still contribute
repeatedly to the frozen fixed-point score; they do not alter corpus identity.
