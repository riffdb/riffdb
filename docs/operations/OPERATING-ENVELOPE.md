# Operating Envelope

RiffDB enforces resource bounds across five layers:

1. **Contract and RiffQL compilers** — static field, command write-graph,
   conflict-key, vector dimension, and query cost-vector bounds.
2. **Application role and capability grants** — per-role scan-row and cost
   budgets derived from compiled query plans.
3. **Service admission and execution** — runtime parameter validation,
   read-after-commit freshness waits, and query execution fuel.
4. **Projection provider admission** — bounded exact-text, tokenized-text
   (BM25/hybrid), long-pattern (trigram/regex), and vector (exact/HNSW) memory
   and checkpoint budgets.
5. **Storage and wire framing** — canonical document, atomic command frame, and
   multi-database file-descriptor ceilings.

This page publishes the enforced ceilings verified together end-to-end against
live `riffdbd` in production default durability mode
(`tests/operating_envelope.rs` and `tests/kitchen_sink_evolution.rs`), so
application authors and operators know where hard limits sit and what happens
when a workload approaches them.

## Commands, bulk operations, and payloads

| Boundary | Limit | Refusal / Behavior |
|---|---|---|
| Canonical document size (`MAX_CANONICAL_DOCUMENT_BYTES`) | 1 MiB | Rejected at compile/validation time |
| Atomic command request (`MAX_ATOMIC_COMMAND_REQUEST_BYTES_V2`) | 4 MiB | Rejected at ingress (`InputInvalid` / frame bound) |
| Atomic command wire frame (`MAX_ATOMIC_COMMAND_FRAME_BYTES_V2`) | 8 MiB | Rejected at transport framing |
| Static command write graph (`MAX_COMMAND_WRITE_GRAPH_BYTES_V1`) | 4 MiB | Compile-time `RDB-C020` (`BoundExceeded`). Unconditionally assigned constant literals (such as `""` on a `string<8000>` field) are charged at their canonical encoded length whether or not `aggregate_bytes` is declared on a bulk list; unoverwritten fields on `mutate` / `init_or_mutate` / `observe_or_initialize` retain field-type maximums. |
| Distinct independent conflict keys (`MAX_COMMAND_CONFLICT_KEYS_V1`) | 256 per command | Compile-time `RDB-C020`. Bulk commands targeting per-item conflict keys cap at 256 distinct keys (for example, 1 shared parent key + 255 per-item keys). |
| Bulk collection elements (`MAX_COLLECTION_COMMAND_ELEMENTS`) | 1,024 per command | Compile-time `RDB-C020` when items share conflict keys within the 4 MiB write graph |
| Bulk mutation instances (`MAX_COLLECTION_COMMAND_MUTATION_INSTANCES_V2`) | 4,096 per command | Compile-time `RDB-C020` |
| Saga steps (`MAX_SAGA_STEPS`) | 16 per saga | Compile-time bound refusal; accumulated saga state capped at 64 KiB |

## Queries and application-role budgets

| Boundary | Limit | Notes |
|---|---|---|
| Access steps per query (`MAX_APPLICATION_QUERY_STEPS`) | 64 | Enforced by query compiler and policy authorizer |
| Encoded query result (`MAX_APPLICATION_QUERY_RESULT_BYTES`) | 4 MiB | Exceeding at runtime returns `ResponseTooLarge` |
| Physical rows scanned per step (`MAX_APPLICATION_QUERY_SCANNED_ROWS`) | 65,535 | Largest ordinary page is 65,534 rows (1 reserved for continuation) |
| Exact-text / exact-predicate page size (`MAX_EXACT_TEXT_PAGE_ROWS_V1`) | 500 rows | Supports offset pagination + `exact_count()` |
| Pattern candidate `max_rows` vs `within` | Up to 65,535 `max_rows` | `pattern_index` declarations with `max_rows > within` (for example `max_rows 4096` with `within 500`) automatically size the role's scan-row budget to `max_rows`. Queries whose trigram prefilter exceeds `max_candidates` fail closed with `ResponseTooLarge`. |

See [Planning and Bounds](../riffql/PLANNING.md),
[Long-Value Pattern Search](../riffql/LONG-PATTERN.md), and
[Build a Sortable, Filterable, Paginated Table](../riffql/DYNAMIC-TABLES.md).

## Vector search (exact KNN and ANN HNSW)

| Boundary | Limit | Notes |
|---|---|---|
| Vector dimension (`MAX_VECTOR_DIMENSION`) | 4,096 `f32` components | Statically enforced at contract compilation (`4097` is refused). Verified live with 4,096-dim streaming writes, checkpoint persistence, and incremental causal `nearest(k)` reads. |
| Exact-only vector partition ceiling (`MAX_EXACT_VECTOR_PARTITION_ROWS_V1`) | 500 rows per org/partition | Applies when `vector_field` omits `ann_threshold` / `recall_target_bps`. Exceeding 500 rows returns `RDB-QUERY-0102` immediately. |
| Partitioned ANN HNSW ceiling (`MAX_VECTOR_ANN_THRESHOLD_ROWS_PER_ORG`) | 1,048,576 rows per org/partition (`16` shards × `65,536` rows) | Engaged when `vector_field` declares `ann_threshold` and `recall_target_bps` together. Supports dependent joins (`for each`) and both root and child entities. |
| Distinct model revisions per vector field | 32 across activated lineage | Enforced offline (`RDB-M109`) and at deploy time |

See [Vector Search](../getting-started/VECTOR-SEARCH.md).

## Search and pattern projection providers

| Boundary | Limit | Notes |
|---|---|---|
| Shared provider working admission budget (`EXACT_PROVIDER_BUDGET_BYTES`) | 1 GiB per database | Shared across exact-text, exact-predicate, tokenized-text, and long-pattern provider slots; transient Unicode NFKC folding scratch is bounded per row rather than multiplied across every row in a partition. |
| Tokenized text documents per partition (`MAX_TOKENIZED_DOCUMENTS_V1`) | 4,096 documents | Supports BM25, phrase, fuzzy (`edit distance <= 2`), snippets, and hybrid RRF with vector fields |
| Tokenized text checkpoint (`MAX_TOKENIZED_CHECKPOINT_BYTES_V1`) | 256 MiB | Persisted across clean restarts and rebuilt from authoritative state on demand |
| Exact-text rows per partition (`MAX_EXACT_TEXT_ROWS_PER_PARTITION_V1`) | 4,096 rows | Exact substring/prefix and `text_key` sorted tables |
| Long-pattern rows per partition (`MAX_LONG_PATTERN_ROWS_PER_PARTITION_V1`) | 65,535 rows | Trigram postings + backtracking-free Thompson NFA regex (`<= 1,024` pattern bytes, `<= 256` states); checkpoint cap 256 MiB |

See [Tokenized Text Search](../riffql/TOKENIZED-TEXT.md) and
[Exact Predicate and Order Families](../riffql/EXACT-PREDICATES.md).

## Reactive live queries

| Boundary | Limit | Notes |
|---|---|---|
| Concurrent watches per database (`MAX_LIVE_QUERY_WATCHES_PER_DATABASE`) | 128 | Additional watches are refused cleanly without disturbing existing streams |
| Buffered updates per watch (`MAX_LIVE_QUERY_BUFFERED_UPDATES`) | 32 | Slow consumers receive a typed `BufferPressure` terminal event |
| Watch stream lifetime (`MAX_LIVE_QUERY_LIFETIME`) | 15 minutes | Reconnect using the retained resume cursor; parameter declarations may appear in any order |

See [Live Named Queries](../reactive/LIVE-QUERIES.md).

## Multi-database process and OS limits

| Boundary | Limit | Operational guidance |
|---|---|---|
| Databases per `riffdbd` process (`MAX_DATABASES_PER_PROCESS`) | 512 | Each database maintains its own isolated authoritative store and projection root. |
| Host open file descriptors (`ulimit -n` / `LimitNOFILE`) | Recommended `>= 8,192` | Linux defaults (`1,024`) are sufficient for single-database development but should be raised to at least `8,192` (`65,536` for dense multi-tenant hosts near 512 databases). |

See [Multiple Databases](MULTIPLE-DATABASES.md) and
[Production Systemd Deployment](PRODUCTION-DEPLOYMENT.md).

## Online schema evolution envelope

Populated databases support combining root/child aggregates, vector fields,
full-text `text_index`, `pattern_index`, sorted/composite `text_key` indexes,
`secret` fields, bulk `decide` commands, and live reactive watches across
multi-version online evolution:

- **Additive optional changes** (`v1 -> v2`, or `v3 -> v4` after a migration)
  deploy online without backfill; pre-existing rows normalize absent optional
  fields to `null` uniformly across queries, sorted projections (`nulls last` /
  `nulls first`), and row policies.
- **Required fields and new indexes over existing data** (`v2 -> v3`) execute
  online through a checked Gate-A `.riffm` migration (`CheckContractMigration`
  followed by `ApplyContractMigration`) without downtime on sibling databases
  and survive clean restarts cleanly.
- **Lineage retention:** Keep ancestor contract bundles/sources in the project
  lineage so offline lock checks (`riffdb check --locked`) and fresh
  `riffdb dev` sessions replay the full evolution chain accurately.

See [Evolving a Populated Application End to End](../contracts/EVOLUTION-WALKTHROUGH.md)
and [Contract Migrations](../contracts/MIGRATIONS.md).

## Continuous verification

The limits and feature intersections on this page are exercised against live
`riffdbd` in two repository integration suites:

- `tests/operating_envelope.rs` — cross-layer static constant checks plus live
  tests for 4,096-dim streaming vectors, >500-row ANN vector dependent joins,
  multi-tenant 12-slot FTS/hybrid/pattern + restart recovery with accented
  UTF-8, bulk `string<8000>` literal + conditional `init_or_mutate` at the
  256-conflict-key ceiling, and child-entity vector + cross-aggregate writes.
- `tests/kitchen_sink_evolution.rs` — a single multi-tenant application
  combining every major feature populated past 500 rows and evolved live across
  `v1 -> v2 (additive) -> v3 (Gate-A migration backfill) -> v4 (post-migration
  additive)` followed by clean SIGTERM restart recovery.
