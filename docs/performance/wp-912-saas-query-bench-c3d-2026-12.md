# SaaS query performance on C3D, 14 December 2026

> **PostgreSQL ran in Docker in this comparison.** RiffDB ran directly on the host. Use the [paired native and Docker measurements](wp-912-native-postgresql-c3d-2026-12.md) for the comparison with both databases running natively.

The public RiffDB client sustained **11,916 queries per second** at 32 workers across seven reads. PostgreSQL reached **10,343** with individual statements and **8,198** with read-only repeatable-read transactions. At one worker PostgreSQL minimal led the mix. At eight workers the two fastest paths were close, with only four queries per second separating them in the third run.

The single-workload results depend on the query. RiffDB had lower median latency than both PostgreSQL profiles for fuzzy text and hybrid search. PostgreSQL minimal had lower median latency for the other five reads. The four-page cursor scan had the highest public RiffDB p50 at 1,023 µs. At 32 workers the mixed workload's median p99 was 9.60 ms for public RiffDB, 12.76 ms for PostgreSQL minimal and 12.85 ms for safe-app.

This is the WP-912 comparison for ADR-0339 on one fixed dataset. It measures end-to-end behavior and the in-process query path. Release qualification and component cost attribution are outside its scope. The smoke run and three consecutive full runs completed without retries. Each full run passed 20 analytics checks, six write and saga checks and all seven advanced query comparisons. This report covers the advanced queries. The binary and lockfile checksums stayed constant.

## Public client and PostgreSQL

Each cell gives median p50 latency in microseconds followed by median queries per second. Each statistic is summarized separately across three runs. A cursor operation reads all four pages.

| Read | Public gRPC | PG minimal | PG safe-app |
|---|---:|---:|---:|
| Four cursor pages | 1023 µs · 926 QPS | 363 µs · 2720 QPS | 680 µs · 1653 QPS |
| Fuzzy text | 320 µs · 3058 QPS | 487 µs · 2049 QPS | 674 µs · 1493 QPS |
| Regex | 388 µs · 2548 QPS | 262 µs · 3762 QPS | 378 µs · 2619 QPS |
| Nearest join | 502 µs · 1985 QPS | 196 µs · 5252 QPS | 350 µs · 2817 QPS |
| Hybrid RRF | 333 µs · 2998 QPS | 591 µs · 1694 QPS | 730 µs · 1356 QPS |
| Wide page | 311 µs · 3174 QPS | 195 µs · 5038 QPS | 354 µs · 2866 QPS |
| Joined ordering | 319 µs · 3119 QPS | 274 µs · 3595 QPS | 431 µs · 2426 QPS |

## Concurrent mix

The table gives median throughput in queries per second. Both RiffDB paths share the same two PostgreSQL measurements in each run. Each PostgreSQL measurement is counted once.

| Workers | Public gRPC | PG minimal | PG safe-app | In process |
|---:|---:|---:|---:|---:|
| 1 | 2015 | 2202 | 1724 | 17768 |
| 8 | 8963 | 8668 | 6275 | 91386 |
| 32 | 11916 | 10343 | 8198 | 151788 |

The in-process mix records how each nearest join ran. Counts follow run order and exclude warmup. Both routes contribute to the mix.

| Workers | Joins per run | HNSW by run | Exact by run |
|---:|---:|---|---|
| 1 | 14 | 14 / 14 / 14 | 0 / 0 / 0 |
| 8 | 114 | 111 / 108 / 110 | 3 / 6 / 4 |
| 32 | 458 | 438 / 432 / 428 | 20 / 26 / 30 |

## Latency and run-to-run variation

Times are in microseconds. Each latency column and the QPS column show the median of three run statistics. The last column gives throughput for runs 1, 2 and 3 in that order. The p99 values use nearest ranks within each run, so only one of 100 samples can exceed that run’s p99.

### Single worker by workload

| Read | Path | Operations per run | p50 | p95 | p99 | Mean | QPS | QPS by run |
|---|---|---:|---:|---:|---:|---:|---:|---|
| Four cursor pages | Public gRPC | 200 | 1023 | 1281 | 1332 | 1079 | 926 | 805 / 982 / 926 |
| Four cursor pages | PG minimal | 200 | 363 | 388 | 423 | 367 | 2720 | 1792 / 2720 / 2728 |
| Four cursor pages | PG safe-app | 200 | 680 | 719 | 739 | 604 | 1653 | 1653 / 1456 / 1791 |
| Four cursor pages | In process | 200 | 42 | 47 | 56 | 42 | 22991 | 22991 / 22745 / 23992 |
| Fuzzy text | Public gRPC | 200 | 320 | 362 | 377 | 326 | 3058 | 3040 / 3556 / 3058 |
| Fuzzy text | PG minimal | 200 | 487 | 508 | 539 | 487 | 2049 | 1987 / 2049 / 2076 |
| Fuzzy text | PG safe-app | 200 | 674 | 724 | 736 | 669 | 1493 | 1493 / 1472 / 1553 |
| Fuzzy text | In process | 200 | 49 | 59 | 64 | 50 | 19521 | 19952 / 19362 / 19521 |
| Regex | Public gRPC | 200 | 388 | 430 | 442 | 391 | 2548 | 2548 / 2843 / 2482 |
| Regex | PG minimal | 200 | 262 | 307 | 335 | 265 | 3762 | 3470 / 3762 / 4224 |
| Regex | PG safe-app | 200 | 378 | 403 | 479 | 381 | 2619 | 2254 / 2759 / 2619 |
| Regex | In process | 200 | 36 | 40 | 47 | 36 | 26634 | 26670 / 26634 / 24884 |
| Nearest join | Public gRPC | 200 | 502 | 529 | 543 | 503 | 1985 | 2002 / 1985 / 1911 |
| Nearest join | PG minimal | 200 | 196 | 213 | 228 | 189 | 5252 | 4898 / 5252 / 6366 |
| Nearest join | PG safe-app | 200 | 350 | 379 | 389 | 354 | 2817 | 2815 / 2817 / 3183 |
| Nearest join | In process | 200 | 50 | 58 | 62 | 50 | 19573 | 19573 / 19904 / 19519 |
| Hybrid RRF | Public gRPC | 200 | 333 | 364 | 383 | 332 | 2998 | 2998 / 3193 / 2866 |
| Hybrid RRF | PG minimal | 200 | 591 | 615 | 635 | 589 | 1694 | 1694 / 1691 / 1844 |
| Hybrid RRF | PG safe-app | 200 | 730 | 791 | 803 | 736 | 1356 | 1309 / 1356 / 1416 |
| Hybrid RRF | In process | 200 | 49 | 57 | 64 | 50 | 19630 | 19531 / 19729 / 19630 |
| Wide page | Public gRPC | 200 | 311 | 346 | 354 | 314 | 3174 | 3264 / 3174 / 2818 |
| Wide page | PG minimal | 200 | 195 | 219 | 229 | 197 | 5038 | 5038 / 4779 / 5951 |
| Wide page | PG safe-app | 200 | 354 | 381 | 391 | 348 | 2866 | 2866 / 2819 / 3140 |
| Wide page | In process | 200 | 12 | 13 | 22 | 12 | 77911 | 77911 / 79617 / 77309 |
| Joined ordering | Public gRPC | 200 | 319 | 345 | 355 | 320 | 3119 | 3119 / 3389 / 3038 |
| Joined ordering | PG minimal | 200 | 274 | 307 | 315 | 277 | 3595 | 3383 / 3595 / 3868 |
| Joined ordering | PG safe-app | 200 | 431 | 477 | 485 | 411 | 2426 | 2426 / 2237 / 2651 |
| Joined ordering | In process | 200 | 57 | 65 | 68 | 57 | 17155 | 17217 / 17155 / 16864 |

### Seven reads in rotation

| Workers | Path | Operations per run | p50 | p95 | p99 | Mean | QPS | QPS by run |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | Public gRPC | 100 | 375 | 1124 | 1157 | 495 | 2015 | 2045 / 1906 / 2015 |
| 1 | PG minimal | 100 | 470 | 1225 | 1358 | 453 | 2202 | 2202 / 1987 / 2305 |
| 1 | PG safe-app | 100 | 514 | 1374 | 1545 | 579 | 1724 | 1527 / 1763 / 1724 |
| 1 | In process | 100 | 54 | 74 | 136 | 55 | 17768 | 17768 / 17667 / 17777 |
| 8 | Public gRPC | 800 | 662 | 2139 | 2695 | 869 | 8963 | 8963 / 9018 / 8614 |
| 8 | PG minimal | 800 | 793 | 2001 | 2796 | 880 | 8668 | 8668 / 8706 / 8610 |
| 8 | PG safe-app | 800 | 1123 | 2374 | 3147 | 1227 | 6275 | 6322 / 6275 / 6184 |
| 8 | In process | 800 | 87 | 123 | 141 | 84 | 91386 | 91659 / 91386 / 90909 |
| 32 | Public gRPC | 3200 | 1937 | 7550 | 9602 | 2618 | 11916 | 12117 / 11916 / 11832 |
| 32 | PG minimal | 3200 | 2039 | 7382 | 12756 | 2765 | 10343 | 10343 / 10298 / 10407 |
| 32 | PG safe-app | 3200 | 3107 | 7999 | 12849 | 3662 | 8198 | 8155 / 8228 / 8198 |
| 32 | In process | 3200 | 86 | 125 | 3100 | 138 | 151788 | 151788 / 136828 / 188835 |

## What was checked

The [query verification guide](../query-and-projection-population.md) describes the result checks. For each advanced read, the benchmark compared all four ordered answers with a separate Rust reference before starting the advanced warmups. The comparison rejects missing or extra rows, an incorrect value, a changed order or a misplaced page boundary. Each timed operation then executed the read and materialized its result. The full reference comparison stayed outside the timed loop.

| Read | Seed and expected answer |
|---|---|
| Four cursor pages | 128 tasks in priority and ID order, four pages of 32 with project IDs and no continuation after page four. PostgreSQL uses four keyset reads. |
| Fuzzy text | 128 four-token documents containing UTF-8 text. Sixteen match and eight contain both terms. Return ten ranked IDs and exact highlights for `conect fail` with `english_stem_v2` and edit distance at most one. |
| Regex | Six of 64 lines match the leader timeout expression. Check the log IDs and highlighted match. The public client extracts the snippet from each returned line. |
| Nearest join | Ten tasks from 128 eight-dimensional vectors, ordered by Euclidean distance to task one. Compare task IDs, project IDs and tiers against an exhaustive ranking. |
| Hybrid RRF | Rank the 16 text candidates by text and distance, combine the two ranks with equal integer weights and a rank constant of 60, and check the top ten including highlights and project IDs. |
| Wide page | Read all 16 spans with their complete payloads. Two contain 32,000 bytes of padding each and fourteen contain 2,000 each. The page fits within the byte budget. |
| Joined ordering | Filter 32 runs and 102 attribute records. Eight runs qualify. Order six by the joined latency value and put the two missing values last. |

The public path uses a Rust client over loopback gRPC with an application role and a live server. A final vector refresh aligns the projection with the populated data before reads. The public join follows a declared task reference with one related row per task across eight distinct project IDs. In process and in PostgreSQL the join looks up eight project rows. The public path includes transport, authorization and decoding. The in-process path uses prepared state and omits those costs.

The in-process nearest test waits for graph construction and requires the warm 128-node HNSW graph on every dedicated read. The public API reports ordered results without revealing the search route. PostgreSQL ranks exact distances using SQL arithmetic. This small, single-partition test cannot establish recall or throughput for multiple shards, cold graphs, or changing data.

PostgreSQL uses prepared statements. The minimal profile runs each statement independently. Safe-app wraps each logical read in a read-only repeatable-read transaction. The search comparison uses English dictionary stems stored at seed time, bounded Levenshtein distance and integer scoring for a fixed corpus with equal document lengths and single term occurrences. PostgreSQL scores are checked directly. RiffDB exposes order and highlights. These checks establish agreement for this corpus only. A trigram GIN index is available to PostgreSQL, but no particular planner choice is assumed.

## Reproduction

- Clean source at `b1ee95ff61249b67066f64426e56820c816a5462`, RiffDB 0.2.5, `AdvVectorTasks` contract version 1 and query module version 1. The archive's Git revision and SHA-256 digest were checked before execution.
- Eight AMD EPYC 9B14 vCPUs, one NUMA node, 32 GiB provisioned memory, Ubuntu 26.04.1 LTS and a 750 GB balanced persistent disk with ext4. PostgreSQL uses a local Docker volume on the same disk.
- Rust and Cargo 1.99.1 for `x86_64-unknown-linux-gnu`. Locked release builds with no feature overrides. The server uses thin LTO and one code generation unit. The separate benchmark workspace enables test fixtures for columnar, policy and query execution. The daemon uses the default standard redb profile with group commit.
- PostgreSQL 18.6 via the launcher's Docker fallback, `pg_trgm` 1.6 and `fuzzystrmatch` 1.2. A separate container with the launcher settings confirmed fsync, full-page writes and synchronous commit enabled, 256 MiB shared buffers, 4 MiB work memory and 128 maximum connections.

Run the commands below from the clean source on a dedicated guest with the local PostgreSQL 18 image, Docker access and no native `initdb` in the search path. Each invocation creates its own databases. The smoke run is excluded from all timing summaries.

```bash
set -eu
unset POSTGRES_URL RIFFDBD_BIN SKIP_BUILD_RIFFDBD CARGO_TARGET_DIR
./benchmarks/run-saas-query-bench --smoke --json-out smoke.json
for run in 1 2 3
do
    ./benchmarks/run-saas-query-bench --full --json-out "full-$run.json"
done
```

Each full run uses 24 warmups and 200 measured operations per single-workload cell. Each concurrent worker warms up twice, waits at a barrier and executes 100 reads, rotating through the seven workloads in table order with its starting position offset by worker number. Throughput divides total operations by the longest worker duration. Client timings include each call and exclude database setup, connection creation and warmup. Each workload runs in process first, then over gRPC, then with PostgreSQL minimal and safe-app. In the concurrent mix, gRPC runs last. Small differences may reflect host or run order effects.

The [November measurements](wp-912-saas-query-bench-c3d-2026-11.md) used five workloads, a different analyzer and result-count checks. The changed corpus, verification and mix prevent a direct trend comparison.
