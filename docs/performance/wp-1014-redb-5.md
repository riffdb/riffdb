# WP-1014 Storage Engine Move to redb 5.0: C3D Gate (2026-12)

This page records the ADR-0419 decision 7 performance gate for WP-1014, which
moves the RiffDB storage engine from the redb 4.4.0 fork (`fdb728c`) to redb
`=5.0.0` (`riffdb-v5`, rev `d4a20fb`) with no durable format change and updates
`LegacyFileCustody` to hold redb 5.0's full-range OFD lock alongside its whole-file
`flock`. Every run of the gate is listed. None was repeated or dropped.

**Verdict: the gate holds.** Every ADR-0419 decision 7 gated criterion at
Standard 32 clients and every reported Standard 1-client and Hardened metric pass:
Standard base-row write throughput at 32 clients is `5478 docs/s` on `wp1014`
against `5475 docs/s` on `main` (`+0.05%`, `main` spread `1.8%`; paired deltas
`+0.2%`, `-0.1%`, `-0.1%`, `-0.1%` and `+1.4%`), with lower median p50
(`5.34 ms` against `5.39 ms`, `-0.9%`), lower median p99 (`8.92 ms` against
`9.10 ms`, `-2.0%`) and lower median writer busy (`140.5 µs/doc` against
`141.5 µs/doc`, `-0.7%`). Direct synchronous redb 5.0 commits under Hardened at
32 clients also hold (`1728 docs/s` against `1719 docs/s`, `+0.5%`, `main` spread
`1.3%`, writer busy `504.8 µs/doc` against `506.7 µs/doc`).

## Machine and revisions

- **Machine:** C3D: c3d-standard-8, 8 vCPU, AMD EPYC 9B14.
- **main:** `858088e09` (the merge base of the `wp1014` branch, on redb 4.4 fork `fdb728c`).
- **wp1014:** `92a6898dd` (on redb `=5.0.0`, `riffdb-v5` fork `d4a20fb`).
- **Binary digests (SHA-256)**:

| Binary | main (`858088e09`) | wp1014 (`92a6898dd`) |
|---|---|---|
| `riffdbd`, release profile | `3603282544566865fa85a019fce3aca3d1849e0c1ee04bf4d6386b313776e295` | `ec72b97262ad2408cfc27282246ad75de0fcf1aee181286b445c9dde1dcf5563` |
| `riffdb-perf-surface` driver, release, built from wp1014 and used for every run | `c454f717b03f0ce43170026b243019d9c5dce929c918162b3fe3e5bcb3e19629` | (same) |

## Method

One driver script ran 40 interleaved measurements back to back on the host on
2026-12-07 from 08:09 to 08:43 UTC against a fresh `ext4`-backed store directory
on the block root device (avoiding `tmpfs`). Before the measured runs began, the
quiet-host check passed at a 1-minute load average of `0.49` (`0.49 0.43 0.18`),
with periodic package, scrub, log-rotation and trim timers disabled (2 inert
system timers active) and no secondary login during the run.

The harness ran `perf-surface` `base` variant (`PublishDocument`) across five
interleaved pairs. Each pair ran four specifications in order:

1. **Standard at 32 clients** (`100,000` documents) — the ADR-0419 decision 7 gate.
2. **Standard at 1 client** (`20,000` documents) — single-client journaled context.
3. **Hardened at 32 clients** (`100,000` documents, `--redb-commit-profile hardened`) —
   concurrent direct synchronous redb 5.0 write transactions without journal staging.
4. **Hardened at 1 client** (`10,000` documents, `--redb-commit-profile hardened`) —
   single-client direct synchronous redb 5.0 commit cost.

Within every specification, odd pairs (`1, 3, 5`) ran `main` first and `wp1014`
second; even pairs (`2, 4`) ran `wp1014` first and `main` second. Every run
started from an empty directory and removed its database before the next run.

## Pass rule, fixed before the data was seen

ADR-0419 decision 7 gates WP-1014 on Standard `base`-row writes at 32 clients on
the C3D host:

- **Throughput (Standard, 32 clients):** `median(wp1014)` is at least
  `median(main)`, or within `main`'s five-run spread
  `(|median(wp1014) / median(main) - 1| <= (max(main) - min(main)) / median(main))`.
- **Tail latency and writer busy (Standard, 32 clients):** `write_p99_ms` and
  `writer_busy_us_per_doc` do not regress beyond `main`'s five-run spread; a
  figure outside spread only because it improved is not a failure.
- Standard at 1 client and Hardened at 32 and 1 client are reported beside the
  gated criterion so any direct redb commit regression is visible.

## Results by criterion

| Criterion | main median [min to max] | wp1014 median [min to max] | main spread | Delta | Result |
|---|---:|---:|---:|---:|---|
| Standard c32 docs/s (gated) | 5475 [5396 to 5495] | 5478 [5437 to 5487] | 1.8% | +0.1% | Pass |
| Standard c32 p50 ms | 5.39 [5.34 to 5.46] | 5.34 [5.33 to 5.40] | 2.2% | -0.9% | Pass |
| Standard c32 p99 ms (gated) | 9.10 [8.89 to 9.23] | 8.92 [8.84 to 9.05] | 3.7% | -2.0% | Pass |
| Standard c32 writer busy µs/doc (gated) | 141.5 [139.9 to 143.2] | 140.5 [139.9 to 142.7] | 2.3% | -0.7% | Pass |
| Standard c1 docs/s (reported) | 464 [456 to 486] | 470 [463 to 475] | 6.5% | +1.3% | Pass |
| Standard c1 p50 ms (reported) | 2.13 [2.00 to 2.17] | 2.13 [2.10 to 2.14] | 8.0% | 0.0% | Pass |
| Standard c1 p99 ms (reported) | 2.53 [2.51 to 2.57] | 2.56 [2.51 to 2.56] | 2.4% | +1.2% | Pass |
| Hardened c32 docs/s (reported) | 1719 [1706 to 1729] | 1728 [1713 to 1745] | 1.3% | +0.5% | Pass |
| Hardened c32 p50 ms (reported) | 16.60 [16.18 to 18.06] | 16.16 [15.98 to 16.86] | 11.3% | -2.7% | Pass |
| Hardened c32 p99 ms (reported) | 28.40 [28.15 to 28.84] | 28.25 [28.15 to 29.44] | 2.4% | -0.5% | Pass |
| Hardened c1 docs/s (reported) | 143 [141 to 145] | 143 [143 to 145] | 2.8% | 0.0% | Pass |
| Hardened c1 p50 ms (reported) | 6.97 [6.89 to 7.06] | 6.97 [6.89 to 6.97] | 2.4% | 0.0% | Pass |
| Hardened c1 p99 ms (reported) | 7.96 [7.72 to 8.07] | 7.87 [7.86 to 8.03] | 4.4% | -1.1% | Pass |

### Reported stage and byte metrics

| Mode | Writer busy µs/doc (`wp1014` vs `main`) | Commit µs/doc (`wp1014` vs `main`) | Final apply µs/doc (`wp1014` vs `main`) | Frame bytes B/doc (`wp1014` vs `main`) |
|---|---|---|---|---|
| Standard c32 | 140.5 vs 141.5 (-0.7%) | 272.0 vs 275.3 (-1.2%) | 38.8 vs 39.0 (-0.5%) | 5962.5 vs 5962.6 (0.0%) |
| Standard c1 | 366.1 vs 367.0 (-0.2%) | 1484.3 vs 1511.2 (-1.8%) | 86.2 vs 86.8 (-0.7%) | 6750.3 vs 6750.3 (0.0%) |
| Hardened c32 | 504.8 vs 506.7 (-0.4%) | 365.8 vs 368.1 (-0.6%) | none | none |
| Hardened c1 | 6547.0 vs 6561.4 (-0.2%) | 6149.2 vs 6158.8 (-0.2%) | none | none |

Frame bytes per document are unchanged, confirming that the engine move does not
alter journal framing or durable record sizes.

## Every perf run

| profile | clients | pair | revision | docs/s | p50 ms | p99 ms | writer busy µs/doc | commit µs/doc | final apply µs/doc | frame B/doc |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| Standard | 32 | 1 | main | 5475 | 5.39 | 8.89 | 139.9 | 263.9 | 38.7 | 5961.3 |
| Standard | 32 | 1 | wp1014 | 5487 | 5.33 | 8.92 | 140.5 | 270.7 | 38.8 | 5962.4 |
| Standard | 32 | 2 | wp1014 | 5437 | 5.40 | 9.05 | 142.7 | 269.0 | 38.8 | 5961.5 |
| Standard | 32 | 2 | main | 5443 | 5.39 | 9.10 | 141.5 | 275.7 | 39.0 | 5962.8 |
| Standard | 32 | 3 | main | 5482 | 5.36 | 9.00 | 142.0 | 270.4 | 39.3 | 5962.3 |
| Standard | 32 | 3 | wp1014 | 5478 | 5.34 | 8.99 | 139.9 | 272.3 | 38.7 | 5962.7 |
| Standard | 32 | 4 | wp1014 | 5487 | 5.36 | 8.91 | 139.9 | 272.0 | 38.5 | 5962.5 |
| Standard | 32 | 4 | main | 5495 | 5.34 | 9.14 | 140.4 | 275.3 | 38.8 | 5963.5 |
| Standard | 32 | 5 | main | 5396 | 5.46 | 9.23 | 143.2 | 277.3 | 39.6 | 5962.6 |
| Standard | 32 | 5 | wp1014 | 5471 | 5.34 | 8.84 | 141.3 | 278.7 | 39.0 | 5963.7 |
| Standard | 1 | 1 | main | 464 | 2.13 | 2.57 | 367.0 | 1511.2 | 86.8 | 6750.3 |
| Standard | 1 | 1 | wp1014 | 465 | 2.14 | 2.56 | 365.2 | 1509.0 | 86.6 | 6750.3 |
| Standard | 1 | 2 | wp1014 | 474 | 2.12 | 2.56 | 363.6 | 1471.7 | 85.9 | 6750.3 |
| Standard | 1 | 2 | main | 462 | 2.13 | 2.51 | 360.7 | 1529.5 | 86.2 | 6750.3 |
| Standard | 1 | 3 | main | 475 | 2.10 | 2.54 | 368.7 | 1471.8 | 87.0 | 6750.3 |
| Standard | 1 | 3 | wp1014 | 475 | 2.10 | 2.56 | 366.1 | 1464.3 | 85.6 | 6750.3 |
| Standard | 1 | 4 | wp1014 | 463 | 2.13 | 2.51 | 367.3 | 1515.8 | 87.1 | 6750.3 |
| Standard | 1 | 4 | main | 456 | 2.17 | 2.53 | 370.6 | 1544.3 | 87.2 | 6750.3 |
| Standard | 1 | 5 | main | 486 | 2.00 | 2.53 | 363.0 | 1419.9 | 86.3 | 6750.3 |
| Standard | 1 | 5 | wp1014 | 470 | 2.13 | 2.52 | 367.4 | 1484.3 | 86.2 | 6750.3 |
| Hardened | 32 | 1 | main | 1719 | 16.26 | 28.84 | 506.7 | 368.3 | 0.0 | 0.0 |
| Hardened | 32 | 1 | wp1014 | 1728 | 16.00 | 28.59 | 504.8 | 365.8 | 0.0 | 0.0 |
| Hardened | 32 | 2 | wp1014 | 1713 | 16.19 | 29.44 | 509.8 | 370.8 | 0.0 | 0.0 |
| Hardened | 32 | 2 | main | 1719 | 16.63 | 28.82 | 506.7 | 368.1 | 0.0 | 0.0 |
| Hardened | 32 | 3 | main | 1729 | 16.18 | 28.40 | 502.7 | 364.2 | 0.0 | 0.0 |
| Hardened | 32 | 3 | wp1014 | 1745 | 15.98 | 28.25 | 498.7 | 359.7 | 0.0 | 0.0 |
| Hardened | 32 | 4 | wp1014 | 1721 | 16.86 | 28.19 | 505.7 | 367.1 | 0.0 | 0.0 |
| Hardened | 32 | 4 | main | 1706 | 18.06 | 28.33 | 509.3 | 370.6 | 0.0 | 0.0 |
| Hardened | 32 | 5 | main | 1722 | 16.60 | 28.15 | 505.3 | 366.1 | 0.0 | 0.0 |
| Hardened | 32 | 5 | wp1014 | 1736 | 16.16 | 28.15 | 500.9 | 361.8 | 0.0 | 0.0 |
| Hardened | 1 | 1 | main | 144 | 6.93 | 7.79 | 6518.7 | 6116.8 | 0.0 | 0.0 |
| Hardened | 1 | 1 | wp1014 | 144 | 6.89 | 7.92 | 6487.3 | 6092.2 | 0.0 | 0.0 |
| Hardened | 1 | 2 | wp1014 | 143 | 6.97 | 7.87 | 6547.0 | 6150.1 | 0.0 | 0.0 |
| Hardened | 1 | 2 | main | 143 | 6.97 | 7.96 | 6561.4 | 6158.8 | 0.0 | 0.0 |
| Hardened | 1 | 3 | main | 145 | 6.89 | 7.72 | 6463.9 | 6066.1 | 0.0 | 0.0 |
| Hardened | 1 | 3 | wp1014 | 143 | 6.97 | 8.03 | 6558.2 | 6157.2 | 0.0 | 0.0 |
| Hardened | 1 | 4 | wp1014 | 145 | 6.90 | 7.86 | 6474.1 | 6079.8 | 0.0 | 0.0 |
| Hardened | 1 | 4 | main | 142 | 7.02 | 7.97 | 6592.9 | 6195.1 | 0.0 | 0.0 |
| Hardened | 1 | 5 | main | 141 | 7.06 | 8.07 | 6625.5 | 6230.2 | 0.0 | 0.0 |
| Hardened | 1 | 5 | wp1014 | 143 | 6.97 | 7.86 | 6547.4 | 6149.2 | 0.0 | 0.0 |
