# Checking query results before measuring performance

An application can return ten plausible records in the wrong order. Before
comparing query latency, check which records the caller sees, how they are
ordered, and where each page ends. Use the same input rows and principal
scope for every path.

## Populate a stable read set

1. Use compiled commands to create the records, related rows, and embeddings.
   Record the last commit sequence. Stop writes for a repeatable comparison.
2. Wait for the required projection frontier before starting a measurement.
   An indexed expansion after a nearest-neighbor search must read the same
   application head as the ranked rows. Treat a freshness refusal as a failed
   attempt. See [Vector Search](getting-started/VECTOR-SEARCH.md).
3. Verify the ordered keys, returned fields, and result counts against an
   independently calculated answer. For a stream, check page sizes, the
   continuation on each intermediate page, and termination. A cursor binds
   continuation state across requests. Each request still reads its own
   snapshot.
4. Separate the first query after a restart from warm queries. Confirm actual
   graph use before attributing measurements to HNSW. A correct top ten can
   also come from an exact scan. A small partition cannot demonstrate
   performance across multiple graph shards.

## Reproduce the comparison

From a source checkout, use an unprivileged account with the pinned Rust
toolchain, Python 3, and PostgreSQL 18 including the `pg_trgm` and
`fuzzystrmatch` extensions. Run the following commands on an isolated host.
The harness drops and recreates benchmark tables. **Keep
`POSTGRES_URL` unset** so the launcher uses a disposable database.

```bash
unset POSTGRES_URL RIFFDBD_BIN SKIP_BUILD_RIFFDBD CARGO_TARGET_DIR
export PATH="$(pg_config --bindir):$PATH"
./benchmarks/run-saas-query-bench --self-test
./benchmarks/run-saas-query-bench --smoke --json-out smoke.json
```

When native PostgreSQL tools are unavailable, skip the `pg_config` step.
The launcher can use Docker with the `postgres:18` image and a fresh
database volume. The container and native configurations differ in work
memory, so record which one you used when comparing runs.

For a direct comparison, use `benchmarks/run-saas-postgres-comparison`
with `native` or `docker`, then `smoke` or `full`, then a fresh output
directory. Set `PG_BIN_DIR` to the absolute path of the PostgreSQL 18
tools. Docker mode checks that the server executable matches the native
one. Both modes use 4 MiB of work memory and the same UTF-8 locale.
Compare the saved `settings` files and alternate which mode goes first.
Use the native results when comparing two databases running directly on
the host. The paired difference includes the network path and runtime
environment as well as the container itself.

The self-test checks compilation and seed bounds. The smoke run checks the
actual results from RiffDB and both PostgreSQL profiles. For a longer run,
use `--full` and a fresh output filename. Keep the source revision, host
specifications, database settings, and seed distribution with each result.

## Read the report

The `advanced_search_and_cursor.verified_ordered_rows` map records the
number of rows that passed comparison for each workload. Older reports
with only a parity counter cannot establish ordered equality.

| Workload | What to check in the fixed dataset |
| --- | --- |
| Cursor scan | Four pages of 32 tasks with ranks and project IDs |
| Fuzzy text | Ten ranked hits with exact UTF-8 highlights using `english_stem_v2` |
| Regular expression | Six log IDs and the full highlighted match |
| Vector join | Ten nearest task IDs and their related project IDs and tiers |
| Hybrid search | Ten hits from the same text candidates, ordered by reciprocal rank fusion |
| Wide page | Sixteen spans with their complete payloads |
| Joined ordering | Eight runs including the two with missing sort values, placed last |

The dedicated in-process vector measurement checks that every request
used a warm 128-node graph. Under concurrent load, a busy cache can
route a request to exact search. The `vector_routes` map records the
HNSW and exact counts for each worker count in the seven-workload mix.
Both contribute to the reported throughput. The public client returns
ordered results without reporting which search path served a request.

Compare public gRPC costs with database client costs. The in-process path
excludes network and service overhead. The public regex measurement
includes extracting the snippet from the returned line on the client.
The PostgreSQL minimal profile uses individual statements. The safe-app
profile wraps each advanced read in a read-only repeatable-read transaction.
Both use durable PostgreSQL settings when started by the launcher.

The search fixture uses short documents with equal token counts and
single occurrences of the matched terms. Its PostgreSQL calculation
reproduces fixed-point scoring for that corpus. These measurements do
not establish general equivalence between the engines' analyzers.
See [Tokenized Text Search](riffql/TOKENIZED-TEXT.md) and
[Long-Value Pattern Search](riffql/LONG-PATTERN.md) for the supported
operators and bounds.
