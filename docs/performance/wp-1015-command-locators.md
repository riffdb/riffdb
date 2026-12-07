# WP-1015 Command Locators: C3D Gate and 2,000,000-Command Run (2026-12)

This page records the ADR-0420 performance gate for WP-1015, which moves command
locators from the in-memory `NativeLocatorPool` into the redb `COMMAND_LOCATORS`
table. Every run of the gate is listed. None was repeated or dropped.

**Latest verdict ([eighth run](#eighth-run)): the gate holds.** Every ADR-0420
gated criterion and every reported Hardened metric pass: Standard throughput at
32 clients is within 0.2% of main (6125 against 6135 docs/s) with lower p50, p99
and writer busy than main, sustained RSS across 2,100,000 documents stays at
425.8 to 489.9 MiB (ratio 1.0337, exit 0, no refusal), and clean reopen
readiness is 33 to 60 ms at 2,097,863 commands against 32 to 33 ms at 20,000.

**First-run verdict (historical, sections immediately below): the gate did not
hold.** Standard throughput at 32 clients was 11.0% below main, outside main's
8.9% spread. Readiness after reopen also grew with history: 48 ms for a
20,000-command store against 392 ms for the 2,089,026-command store. The other
gated criteria held: Standard p50 and p99 at 32 clients, Standard throughput,
p50 and p99 at 1 client, and flat RSS across the sustained run with no refusal.
Runs 1 through 8 follow in chronological order.

## Machine and revisions

- **Machine:** C3D: c3d-standard-8, 8 vCPU, AMD EPYC 9B14.
- **main:** `99946e24d` (the merge base of the `wp1015` branch).
- **wp1015:** `5d1d79ff4`.
- **Binary digests (SHA-256)**, all built on the host:

| Binary | main | wp1015 |
|---|---|---|
| `riffdbd`, release profile | `891a921dda2d5b28c3eba93994924cc98a1b3bd0b66a11d732904bd35191f29a` | `24f6a3b6911492e8e7116dec43702ca788a147a809fbdf742f9b6ac25be6cb3d` |
| `riffdbd`, profiling profile | `5eefccc8a0eac93cd1934e19998ca05c7e340b6f4809561a0cd4b0fc784985af` | `25631129918fc4556bd2cca7d21d7c345a59bb79d2c466c114750081372355a2` |
| `riffdb-perf-surface` driver, release, built from wp1015 and used for every run | `5ae682bfef125d4d665f9b115f6d215d61a963f897d7c1fd26f80fc56730eefe` | (same) |

## Method

One driver script ran four modes back to back on the same host, from
2026-12-04 19:18 to 20:11 UTC. Each mode ran to completion.

1. **perf** (35 min): `perf-surface` `base` variant (PublishDocument) with
   release daemons. There were five pairs. Each pair ran four specs in this
   order: Standard at 32 clients (100,000 documents), Standard at 1 client
   (20,000), Hardened at 32 clients (100,000) and Hardened at 1 client
   (10,000). Within each spec, odd pairs ran main first and even pairs ran
   wp1015 first. Every run used a fresh store.
2. **ckpt** (8 min): Standard at 32 clients, 300,000 documents, with
   profiling-profile daemons. There were three pairs, each running main first.
   A bpftrace uprobe/uretprobe on
   `SharedRedb::materialize_checkpoint_batch` recorded the count, total and
   maximum duration of each checkpoint materialization.
3. **sustain** (10 min): the wp1015 release daemon ran the Standard profile at
   32 clients for 2,100,000 documents under default retention. The run kept its
   store afterwards. A sampler took the daemon's RSS (`VmRSS`) and its metrics
   every 10 s. It recorded committed commands as the sum of
   `riffdb_commit_batch_size_sum`. A second store of 20,000 documents was then
   written the same way for the reopen comparison.
4. **reopen**: the wp1015 daemon reopened each kept store three times, with the
   sustained run's command line pointed at that store. Readiness is the wall time
   from process start to the `riffdbd-ready-v1` line. The daemon's startup census
   (`riffdb-startup-stages-v1`) gives the time of each stage.

Before the sustain mode ran, the sampler was changed to log committed commands
(`riffdb_commit_batch_size_sum`) as well as group commits
(`riffdb_commits_total`). The perf and ckpt modes were already running by then,
and the change affected only the sampler.

## Pass rule, fixed before the data was seen

ADR-0239 states no explicit "within spread" rule. It gives this host's
run-to-run variance as 2 to 4%. The rule applied here is as follows.

- **Throughput, p50 and p99, Standard profile, at 32 and at 1 client:** the
  metric passes when
  `|median(wp1015) / median(main) − 1| ≤ (max(main) − min(main)) / median(main)`
  over main's five runs. A metric outside the spread only because it improved
  is flagged for human judgement and not counted as a fail.
- **RSS:** take the sample nearest 500,000 committed commands and the sample
  nearest 2,000,000. Their ratio must be at most 1.10, with the sustained run
  exiting 0 and no refusal. The mean of the 5 samples around each point is also
  reported.
- **Reopen:** readiness for the sustained store must not grow with history
  compared with the 20,000-command store.
- Writer busy per document, frame bytes per document and checkpoint time are
  reported. Hardened is reported only and not gated.

## Results by criterion

| Criterion | main median [min to max] | wp1015 median [min to max] | main spread | Delta | Result |
|---|---:|---:|---:|---:|---|
| Standard c32 throughput (docs/s) | 5239 [4915 to 5379] | 4664 [4561 to 4745] | 8.9% | −11.0% | **Fail** |
| Standard c32 p50 (ms) | 5.92 [5.73 to 6.28] | 5.94 [5.85 to 6.13] | 9.3% | +0.3% | Pass |
| Standard c32 p99 (ms) | 9.41 [9.31 to 10.30] | 9.75 [9.60 to 10.10] | 10.5% | +3.6% | Pass |
| Standard c1 throughput (docs/s) | 478 [456 to 485] | 467 [411 to 483] | 6.1% | −2.3% | Pass |
| Standard c1 p50 (ms) | 2.09 [2.06 to 2.18] | 2.13 [2.07 to 2.40] | 5.7% | +1.9% | Pass |
| Standard c1 p99 (ms) | 2.57 [2.44 to 2.77] | 2.53 [2.47 to 3.11] | 12.8% | −1.6% | Pass |
| RSS, 2,000,000 against 500,000 commands | | 0.9918 (5-sample means: 1.0042) | | | Pass |
| Sustained run exit and refusals | | exit 0, no refusal | | | Pass |
| Reopen readiness against history | | 48 ms (20,000) against 392 ms (2,089,026) | | | **Fail** |

In each pair, wp1015's Standard c32 throughput was below main's. The paired
deltas were −7.2%, −11.8%, −11.0%, −11.9% and −11.0%. No metric fell outside
the spread because it improved.

### Reported metrics

| Metric | main median | wp1015 median | Delta |
|---|---:|---:|---:|
| Standard c32 writer busy (µs/doc) | 151.9 | 179.4 | +18.1% |
| Standard c1 writer busy (µs/doc) | 392.6 | 423.4 | +7.8% |
| Standard c32 frame bytes (B/doc) | 5952.6 | 5952.5 | −0.0% |
| Standard c1 frame bytes (B/doc) | 6750.3 | 6750.3 | 0.0% |
| Standard c32 final apply (µs/doc) | 28.4 | 57.4 | +102% |
| Standard c1 final apply (µs/doc) | 64.0 | 137.5 | +115% |
| Hardened c32 throughput (docs/s) | 1771 | 1396 | −21.2% (main spread 8.4%) |
| Hardened c32 p50 / p99 (ms) | 15.85 / 28.09 | 21.00 / 41.18 | +32.5% / +46.6% |
| Hardened c32 writer busy (µs/doc) | 490.1 | 642.5 | +31.1% |
| Hardened c1 throughput (docs/s) | 147 | 135 | −8.2% (main spread 15.0%) |
| Hardened c1 p50 / p99 (ms) | 6.80 / 7.86 | 7.36 / 8.57 | +8.2% / +9.0% |
| Hardened c1 writer busy (µs/doc) | 6313.3 | 6891.9 | +9.2% |

Frame bytes are unchanged, as decision 3 requires: frames carry no locator
put. Hardened writes no journal frames, so its frame bytes and final apply are
zero.

## Every perf run

### Standard

| clients | pair | revision | docs/s | p50 ms | p99 ms | writer busy µs/doc | frame B/doc | final apply µs/doc |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 32 | 1 | main | 4915 | 6.28 | 10.30 | 155.3 | 5951.5 | 29.2 |
| 32 | 1 | wp1015 | 4561 | 6.13 | 10.08 | 179.9 | 5952.5 | 57.7 |
| 32 | 2 | wp1015 | 4745 | 5.85 | 9.64 | 176.6 | 5951.5 | 57.0 |
| 32 | 2 | main | 5379 | 5.73 | 9.31 | 147.8 | 5953.4 | 27.9 |
| 32 | 3 | main | 5239 | 5.92 | 9.41 | 151.9 | 5952.3 | 28.4 |
| 32 | 3 | wp1015 | 4664 | 5.94 | 9.75 | 179.4 | 5952.7 | 57.4 |
| 32 | 4 | wp1015 | 4725 | 5.87 | 9.60 | 176.5 | 5952.1 | 56.9 |
| 32 | 4 | main | 5366 | 5.73 | 9.36 | 148.8 | 5955.4 | 27.9 |
| 32 | 5 | main | 5197 | 5.94 | 9.67 | 152.3 | 5952.6 | 28.5 |
| 32 | 5 | wp1015 | 4623 | 6.03 | 10.10 | 180.5 | 5952.8 | 57.8 |
| 1 | 1 | main | 468 | 2.13 | 2.57 | 392.6 | 6750.3 | 64.0 |
| 1 | 1 | wp1015 | 467 | 2.13 | 2.53 | 423.4 | 6750.3 | 137.5 |
| 1 | 2 | wp1015 | 467 | 2.12 | 2.67 | 423.2 | 6750.3 | 137.8 |
| 1 | 2 | main | 478 | 2.07 | 2.66 | 399.3 | 6750.3 | 63.8 |
| 1 | 3 | main | 479 | 2.09 | 2.49 | 390.6 | 6750.3 | 63.7 |
| 1 | 3 | wp1015 | 462 | 2.15 | 2.53 | 423.4 | 6750.3 | 137.1 |
| 1 | 4 | wp1015 | 483 | 2.07 | 2.47 | 417.5 | 6750.3 | 135.7 |
| 1 | 4 | main | 485 | 2.06 | 2.44 | 389.8 | 6750.3 | 65.4 |
| 1 | 5 | main | 456 | 2.18 | 2.77 | 423.9 | 6750.3 | 67.5 |
| 1 | 5 | wp1015 | 411 | 2.40 | 3.11 | 514.3 | 6750.3 | 181.0 |

### Hardened

| clients | pair | revision | docs/s | p50 ms | p99 ms | writer busy µs/doc |
|---:|---:|---|---:|---:|---:|---:|
| 32 | 1 | main | 1816 | 15.59 | 28.09 | 477.5 |
| 32 | 1 | wp1015 | 1424 | 19.28 | 41.11 | 628.9 |
| 32 | 2 | wp1015 | 1396 | 21.00 | 42.45 | 642.5 |
| 32 | 2 | main | 1865 | 15.30 | 27.52 | 463.0 |
| 32 | 3 | main | 1771 | 15.85 | 28.09 | 490.1 |
| 32 | 3 | wp1015 | 1386 | 21.48 | 42.56 | 646.7 |
| 32 | 4 | wp1015 | 1384 | 21.82 | 41.18 | 647.6 |
| 32 | 4 | main | 1723 | 18.46 | 27.81 | 502.6 |
| 32 | 5 | main | 1717 | 16.53 | 29.60 | 507.5 |
| 32 | 5 | wp1015 | 1412 | 19.76 | 40.56 | 632.2 |
| 1 | 1 | main | 151 | 6.61 | 7.61 | 6131.1 |
| 1 | 1 | wp1015 | 140 | 7.12 | 8.43 | 6668.3 |
| 1 | 2 | wp1015 | 135 | 7.36 | 8.61 | 6814.9 |
| 1 | 2 | main | 151 | 6.60 | 7.65 | 6097.0 |
| 1 | 3 | main | 144 | 6.92 | 7.86 | 6455.6 |
| 1 | 3 | wp1015 | 135 | 7.39 | 8.57 | 6923.1 |
| 1 | 4 | wp1015 | 136 | 7.34 | 8.41 | 6891.9 |
| 1 | 4 | main | 147 | 6.80 | 7.93 | 6313.3 |
| 1 | 5 | main | 129 | 7.72 | 8.86 | 6947.0 |
| 1 | 5 | wp1015 | 117 | 8.52 | 9.60 | 7760.5 |

## Checkpoint time

These runs used Standard at 32 clients, 300,000 documents and profiling-profile
daemons. Each wp1015 run took 22 checkpoint materializations against main's
16, and each took about 2.3 times as long.

| pair | revision | docs/s | p99 ms | writer busy µs/doc | final apply µs/doc | checkpoints | total ms | mean ms | max ms | total µs/doc |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | main | 4216 | 11.90 | 175.1 | 29.8 | 16 | 11631.1 | 726.9 | 965.3 | 38.8 |
| 1 | wp1015 | 4064 | 11.10 | 196.6 | 60.8 | 22 | 36739.0 | 1670.0 | 2014.4 | 122.5 |
| 2 | main | 4184 | 12.02 | 175.7 | 29.6 | 16 | 11469.7 | 716.9 | 944.0 | 38.2 |
| 2 | wp1015 | 4065 | 11.27 | 199.5 | 61.5 | 22 | 36764.2 | 1671.1 | 2011.3 | 122.5 |
| 3 | main | 4203 | 11.64 | 173.5 | 29.6 | 16 | 11525.8 | 720.4 | 952.5 | 38.4 |
| 3 | wp1015 | 4013 | 11.17 | 198.1 | 60.9 | 22 | 36752.0 | 1670.5 | 2014.4 | 122.5 |

## Sustained run and RSS

The wp1015 daemon ran the Standard profile at 32 clients for 2,100,000
documents. It exited 0 with no failure line and an empty error stream, with
`rotation_waits=0` and `checkpoint_rotation_waits=0`. It averaged 3654 docs/s,
p50 6.97 ms, p99 12.28 ms and maximum 1194.9 ms. Writer busy was 226.4 µs/doc,
frame bytes 5947.2 B/doc and final apply 63.6 µs/doc, over 40 journal
rotations and 159,850 group commits. The sampler took 57 samples. The last
was at 2,089,026 commands.

| Target (commands) | Nearest sample (commands) | RSS (MiB) | Time since first sample |
|---:|---:|---:|---:|
| 100,000 | 82,611 | 514.6 | 10 s |
| 250,000 | 243,080 | 520.5 | 50 s |
| 500,000 | 511,806 | 522.0 | 121 s |
| 1,000,000 | 995,520 | 519.3 | 251 s |
| 1,500,000 | 1,504,689 | 520.0 | 392 s |
| 2,000,000 | 1,990,050 | 517.7 | 533 s |

RSS ranged from 509.3 MiB to 536.5 MiB over the whole run. The ratio of the
sample at 2,000,000 to the sample at 500,000 is **0.9918**. The 5 samples
nearest 500,000 lie between 436,741 and 586,357 commands and average 519.4 MiB.
The 5 nearest 2,000,000 lie between 1,921,994 and 2,056,298 and average
521.6 MiB. The ratio of those means is **1.0042**.

## Reopen

| Store | Commands | Store size (bytes) | Readiness ms (3 reopens) | RSS at readiness (KiB) | `graph_rest` µs | `process_to_ready` µs |
|---|---:|---:|---|---|---|---|
| small | 20,000 | 410,530,295 | 48, 48, 49 | 47732, 45960, 47468 | 9737, 9838, 9655 | 33201, 32879, 32783 |
| sustained | 2,089,026 | 20,204,589,559 | 393, 390, 392 | 63620, 63164, 63032 | 347026, 349048, 347423 | 373573, 375863, 373510 |

All six reopens exited 0, and none built a locator. Store open, evidence,
structural drain, catalog history, port activation, current views and consumer
recovery took the same time on both stores, within about 0.5 ms. The whole
growth is in `graph_rest`, which grew from about 9.7 ms to about 347 ms. The
census records `graph_rest` as the remainder of production-graph construction
after its three named stages. The 20,000-command store had no journal rotations,
and the sustained store had 40.

## Why the gate fails

**Standard c32 throughput.** In every pair, wp1015's writer busy per document
was higher by 27.5 µs/doc at the median (+18.1%). Its final apply per document
was higher by 29.0 µs/doc (+102%). The checkpoint runs show the same pattern:
writer busy was +22.5 µs/doc and final apply was +31.2 µs/doc. Checkpoint
materialization took 122.5 µs/doc in total against 38.4, with 22
materializations against 16. Frame bytes are unchanged. The measurements are
consistent with the cost of writing `COMMAND_LOCATORS` rows during checkpoint
materialization, which decisions 1 and 2 place in the transaction that writes
each `COMMITS` row, landing on the single writer. With the writer CPU-bound at
32 clients, that cost shows up as throughput. At 1 client the writer is mostly
idle, so throughput and latency stay within the spread. No branch counter has
yet attributed the added time to the locator puts themselves rather than to
another part of materialization. That attribution is the next measurement.

**Reopen readiness.** The time grows with history and sits entirely in the
unnamed remainder of graph construction (`graph_rest`), not in any locator
stage. It amounts to about 0.17 µs per retained command, or about 17 ms per GB
of store. This run does not show whether main has the same growth, because main
was not reopened on an equivalent store. Naming the work inside `graph_rest` and
reopening a main store of equal history are the next measurements.

The gate is unchanged, and no run was repeated.

## After the first run

The run above is the first gate run, and it failed. Three changes followed.
The gate scripts and the pass rule are unchanged, and the gate has not been
rerun on C3D.

1. **The writer keeps one overlay node plan per stage.** Branch counters on a
   local workstation showed what the derived rows cost the writer. Each
   PublishDocument stages 9 derived overlay puts (8 locator rows and 1
   `OUTBOX_PENDING` row). Every overlay insert had built a worst-case node plan
   and then dropped the members it did not use. Creating and dropping the plan
   took about half of each insert's 1.4 to 1.6 µs. A stage now keeps one plan
   and tops it up before each insert. Staging the derived rows fell from 14 to
   16.6 µs/doc to 8.2 µs/doc, and ordinary inserts also got cheaper.
2. **The checkpoint writes the rows the writer derived.** Of the checkpoint's
   57.8 µs/doc, 24.6 µs/doc went to decoding each segment again to rebuild
   rows the writer had already derived from the same manifest. A staged
   segment now carries those rows to its checkpoint in the same process.
   Recovery, receipts and replay still decode. Checkpoint materialization fell
   to 35.6 µs/doc.
3. **Startup asks only whether the outbox is empty.** The readiness growth was
   the bounded-startup outbox health check. With no destination configured, it
   counted every undelivered event. perf-surface configures no destination, so
   its backlog equals its history. Startup and the hibernation idle check now
   read one bounded page.

Local before and after, on a shared workstation. These are not gate evidence.
They use Standard, `base` variant and 50,000 documents at 32 clients, with
four interleaved pairs:

| Build | docs/s (median) | writer busy µs/doc (median) | final apply µs/doc (median) |
|---|---:|---:|---:|
| main | 4596 (4128 to 5166) | 95.3 | 19.4 |
| before (gate branch with timing probes, 4 runs) | 4889 (4555 to 5040) | 103.2 | 38.5 |
| after | 4894 (4595 to 5155) | 91.4 | 29.9 |

The before runs were not interleaved with these, and their probes add a
little writer time. On this host the before build's writer busy and final
apply were clearly higher than main's, but its throughput gap was within the
host's noise. Throughput on this host is not gate evidence either way.

At 1 client (5,000 documents, two pairs), main ran at 510 and 504 docs/s and
the fix at 515 and 492. Final apply per document is still higher than main's
(about 30 against 19 µs/doc at 32 clients), but writer busy is not.

Reopen readiness is now flat with history. Kept stores were reopened three
times each:

| Store | Commands | `graph_rest` µs | Readiness ms |
|---|---:|---|---|
| fix | 20,000 | 6332, 5542, 5774 | 48, 37, 35 |
| fix | 300,000 | 6905, 5347, 5337 | 35, 36, 36 |
| main | 20,000 | 10154, 6066, 6010 | 535, 617, 612 |
| main | 300,000 | 8004, 9125, 20096 | 10562, 9472, 9376 |

Main's `graph_rest` has no slope. Its readiness grows in port activation,
where it builds the in-memory locators this package removes.

## Second run

The gate ran again on 2026-12-05 from 07:33 to 08:43 UTC on the same machine
type, C3D: c3d-standard-8, 8 vCPU, AMD EPYC 9B14. It compared wp1015
`054d3bb28` against main `87d9c0b4c`, the branch's new merge base, using the
same driver, modes and pass rule as the first run.

**Verdict: Standard passed every gated criterion. Hardened regressed badly and
is being fixed before merge.** Hardened is reported only, but a 41% throughput
loss is not acceptable.

### Gated results

| Criterion | main median [min to max] | wp1015 median [min to max] | main spread | Delta | Result |
|---|---|---|---:|---:|---|
| Standard c32 throughput (docs/s) | 6388 [6124 to 6562] | 6271 [6062 to 6284] | 6.9% | −1.8% | Pass |
| Standard c32 p50 (ms) | 4.70 [4.59 to 4.91] | 4.59 [4.55 to 4.76] | 6.8% | −2.3% | Pass |
| Standard c32 p99 (ms) | 7.64 [7.48 to 7.98] | 7.76 [7.40 to 8.01] | 6.5% | +1.6% | Pass |
| Standard c1 throughput (docs/s) | 819 [777 to 854] | 789 [772 to 832] | 9.4% | −3.7% | Pass |
| Standard c1 p50 (ms) | 1.21 [1.16 to 1.27] | 1.25 [1.18 to 1.28] | 9.1% | +3.3% | Pass |
| Standard c1 p99 (ms) | 1.49 [1.37 to 1.54] | 1.56 [1.42 to 1.59] | 11.4% | +4.7% | Pass |
| RSS, 2,000,000 against 500,000 commands | | 1.0189 (5-sample means: 1.0150) | | | Pass |
| Sustained run exit and refusals | | exit 0, no refusal | | | Pass |
| Reopen readiness against history | | 32 ms (20,000) against 33 to 46 ms (2,079,224) | | | Pass |

### Reported metrics

| Metric | main median | wp1015 median | Delta |
|---|---:|---:|---:|
| Standard c32 writer busy (µs/doc) | 137.7 | 140.6 | +2.1% |
| Standard c32 final apply (µs/doc) | 29.2 | 44.3 | +51.7% |
| Standard c32 commit (µs/doc) | 129.2 | 134.2 | +3.9% |
| Standard c1 writer busy (µs/doc) | 374.2 | 391.8 | +4.7% |
| Standard c1 final apply (µs/doc) | 62.5 | 120.4 | +92.6% |
| Hardened c32 throughput (docs/s) | 2465 [2441 to 2513] | 1452 [1384 to 1470] | −41.1% (main spread 2.9%) |
| Hardened c32 p50 / p99 (ms) | 13.34 / 19.73 | 20.19 / 42.20 | +51.3% / +113.9% |
| Hardened c32 writer busy (µs/doc) | 331.8 | 615.6 | +85.5% |
| Hardened c32 commit (µs/doc) | 216.8 | 494.9 | +128.3% |
| Hardened c1 throughput (docs/s) | 313 [312 to 342] | 205 [204 to 205] | −34.5% (main spread 9.6%) |
| Hardened c1 p50 / p99 (ms) | 3.18 / 3.65 | 4.80 / 6.17 | +50.9% / +69.0% |
| Hardened c1 writer busy (µs/doc) | 2763.8 | 4434.3 | +60.4% |
| Hardened c1 commit (µs/doc) | 2413.3 | 4042.4 | +67.5% |

Frame bytes per document are unchanged (5937.9 against 5938.4 at 32 clients).
Hardened writes no journal frames, so its frame bytes and final apply are 0.
Every Hardened pair moved the same way.

### Every perf run

| profile | clients | pair | revision | docs/s | p50 ms | p99 ms | writer busy µs/doc | final apply µs/doc |
|---|---:|---:|---|---:|---:|---:|---:|---:|
| Standard | 32 | 1 | main | 6319 | 4.70 | 7.64 | 137.7 | 28.7 |
| Standard | 32 | 1 | wp1015 | 6284 | 4.55 | 7.61 | 139.2 | 44.0 |
| Standard | 32 | 2 | wp1015 | 6271 | 4.59 | 7.76 | 141.4 | 44.8 |
| Standard | 32 | 2 | main | 6562 | 4.59 | 7.48 | 135.5 | 28.8 |
| Standard | 32 | 3 | main | 6448 | 4.68 | 7.48 | 138.6 | 29.3 |
| Standard | 32 | 3 | wp1015 | 6281 | 4.56 | 7.40 | 137.6 | 43.2 |
| Standard | 32 | 4 | wp1015 | 6062 | 4.76 | 7.81 | 141.7 | 44.3 |
| Standard | 32 | 4 | main | 6124 | 4.91 | 7.98 | 143.3 | 29.9 |
| Standard | 32 | 5 | main | 6388 | 4.72 | 7.72 | 137.5 | 29.2 |
| Standard | 32 | 5 | wp1015 | 6094 | 4.72 | 8.01 | 140.6 | 44.7 |
| Standard | 1 | 1 | main | 833 | 1.19 | 1.41 | 374.2 | 62.5 |
| Standard | 1 | 1 | wp1015 | 832 | 1.18 | 1.42 | 378.5 | 117.6 |
| Standard | 1 | 2 | wp1015 | 831 | 1.19 | 1.42 | 391.8 | 120.2 |
| Standard | 1 | 2 | main | 854 | 1.16 | 1.37 | 371.6 | 62.0 |
| Standard | 1 | 3 | main | 819 | 1.21 | 1.49 | 370.1 | 61.6 |
| Standard | 1 | 3 | wp1015 | 789 | 1.25 | 1.56 | 393.5 | 121.3 |
| Standard | 1 | 4 | wp1015 | 772 | 1.28 | 1.59 | 390.4 | 120.4 |
| Standard | 1 | 4 | main | 785 | 1.26 | 1.51 | 381.8 | 63.5 |
| Standard | 1 | 5 | main | 777 | 1.27 | 1.54 | 380.7 | 62.6 |
| Standard | 1 | 5 | wp1015 | 783 | 1.26 | 1.57 | 394.9 | 121.6 |
| Hardened | 32 | 1 | main | 2497 | 13.36 | 19.00 | 323.4 | 0 |
| Hardened | 32 | 1 | wp1015 | 1452 | 20.19 | 41.04 | 614.2 | 0 |
| Hardened | 32 | 2 | wp1015 | 1384 | 21.76 | 42.20 | 648.6 | 0 |
| Hardened | 32 | 2 | main | 2513 | 13.34 | 19.08 | 320.8 | 0 |
| Hardened | 32 | 3 | main | 2444 | 13.37 | 19.73 | 333.1 | 0 |
| Hardened | 32 | 3 | wp1015 | 1440 | 19.94 | 42.52 | 621.1 | 0 |
| Hardened | 32 | 4 | wp1015 | 1455 | 20.35 | 42.21 | 615.6 | 0 |
| Hardened | 32 | 4 | main | 2441 | 12.12 | 20.47 | 335.4 | 0 |
| Hardened | 32 | 5 | main | 2465 | 12.01 | 20.21 | 331.8 | 0 |
| Hardened | 32 | 5 | wp1015 | 1470 | 19.94 | 41.53 | 607.8 | 0 |
| Hardened | 1 | 1 | main | 342 | 2.91 | 3.27 | 2520.0 | 0 |
| Hardened | 1 | 1 | wp1015 | 204 | 5.34 | 6.52 | 4476.2 | 0 |
| Hardened | 1 | 2 | wp1015 | 205 | 5.31 | 6.51 | 4476.0 | 0 |
| Hardened | 1 | 2 | main | 339 | 2.92 | 3.38 | 2543.1 | 0 |
| Hardened | 1 | 3 | main | 312 | 3.19 | 3.72 | 2772.9 | 0 |
| Hardened | 1 | 3 | wp1015 | 205 | 4.80 | 6.17 | 4421.1 | 0 |
| Hardened | 1 | 4 | wp1015 | 205 | 4.80 | 6.07 | 4434.3 | 0 |
| Hardened | 1 | 4 | main | 312 | 3.19 | 3.69 | 2771.7 | 0 |
| Hardened | 1 | 5 | main | 313 | 3.18 | 3.65 | 2763.8 | 0 |
| Hardened | 1 | 5 | wp1015 | 205 | 4.79 | 6.06 | 4433.7 | 0 |

### Checkpoint time

Standard, 32 clients, 300,000 documents, profiling-profile daemons:

| pair | revision | docs/s | p99 ms | writer busy µs/doc | final apply µs/doc | checkpoints | total ms | mean ms | max ms | total µs/doc |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | main | 5766 | 8.63 | 146.6 | 28.8 | 16 | 11661.3 | 728.8 | 952.1 | 38.9 |
| 1 | wp1015 | 5801 | 8.55 | 146.7 | 44.5 | 22 | 21170.7 | 962.3 | 1189.9 | 70.6 |
| 2 | main | 5700 | 8.65 | 148.6 | 29.0 | 16 | 11599.4 | 725.0 | 963.2 | 38.7 |
| 2 | wp1015 | 5723 | 8.61 | 147.8 | 44.8 | 22 | 21416.6 | 973.5 | 1209.3 | 71.4 |
| 3 | main | 5731 | 8.72 | 147.6 | 28.9 | 16 | 11537.3 | 721.1 | 944.6 | 38.5 |
| 3 | wp1015 | 5712 | 9.02 | 149.4 | 45.0 | 22 | 21703.7 | 986.5 | 1221.4 | 72.3 |

### Sustained run and RSS

The wp1015 daemon ran 2,100,000 documents at 32 clients and exited 0, at
5041 docs/s, p50 4.99 ms, p99 9.94 ms and maximum 884.0 ms, over 40 rotations
with no rotation wait. RSS ranged from 483.6 MiB to 544.3 MiB:

| Target (commands) | Nearest sample (commands) | RSS (MiB) |
|---:|---:|---:|
| 100,000 | 114,095 | 502.0 |
| 250,000 | 227,978 | 515.4 |
| 500,000 | 507,880 | 530.8 |
| 1,000,000 | 989,083 | 540.3 |
| 1,500,000 | 1,481,848 | 534.4 |
| 2,000,000 | 1,987,080 | 540.8 |

This time main ran the same sustained load as well. It failed at
PublishDocument 664,640 with `OutcomeUnknown` and exited 1. Its last sample, at
625,534 commands, held 3407.2 MiB, up from 1012.7 MiB at 119,609 commands.

### Reopen

| Store | Commands | Readiness ms (3 reopens) | RSS at readiness (KiB) | `graph_rest` µs | `port_activation` µs |
|---|---:|---|---|---|---|
| wp1015 small | 20,000 | 32, 32, 32 | 42340, 42080, 41828 | 4559, 4402, 4227 | 63, 79, 60 |
| wp1015 sustained | 2,079,224 | 46, 35, 33 | 42964, 43900, 44060 | 3850, 3731, 3908 | 64, 62, 61 |
| main small | 20,000 | 794, 1354, 1261 | 137320, 137896, 138668 | 4624, 4902, 5172 | 762244, 1321057, 1221230 |
| main sustained (failed run) | 625,534 | 38249, 36444, 36295 | 3361980, 3391904, 3399612 | 5659, 5370, 4543 | 34760676, 36400615, 36264877 |

### Hardened

Hardened writes each command's locator and pending-outbox rows inside its own
synchronous commit, on the writer. Its throughput fell 41.1% at 32 clients and
34.5% at 1 client, with writer busy up 85.5% and 60.4%. The cause and the fix
follow in the next section.

## Hardened cause and fix

Local counters, on the development workstation, timed each stage of the
Hardened commit in main and wp1015 builds that carried the same probes:
perf-surface base PublishDocument, 20,000 documents at 32 clients.

| Stage, µs per document | main | wp1015 at 054d3bb28 |
|---|---:|---:|
| Writing the `COMMITS` row and its derived rows | n/a | 54 to 89 |
| of which decoding the segment again | n/a | 37 to 62 |
| of which inserting 8 locator rows | n/a | 13 to 21 |
| of which inserting the pending-outbox row | n/a | 1.5 to 2.3 |

With no frame, a Hardened commit wrote the writer's segment through the
journal mutation path, which decodes the canonical segment to derive its
rows. The writer had derived the same rows from the same manifest moments
earlier (decision 3), so most of the added writer time was a second
derivation. The fix writes the writer's rows directly, as the Standard
checkpoint does under Amendment 3. Every segment the writer did not build
still decodes. This is proposed as ADR-0420 Amendment 4, and the real-daemon
proof `a_hardened_commit_writes_exactly_the_rows_its_writer_derived` failed
before the fix with "the Hardened writer decoded 79 segment(s) it had just
built".

Local results, interleaved, the same probes in every build. The workstation's
run-to-run spread is wide, so compare within a round.

| Round | Clients | Documents | main docs/s | before | after | main writer busy µs/doc | before | after |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 32 | 20,000 | 1438 | 1001 | 1492 | 615.9 | 899.5 | 605.7 |
| 2 | 32 | 20,000 | 674 | 624 | 677 | 1315.0 | 1433.6 | 1316.9 |
| 1 | 1 | 3,000 | 85 | 123 | 133 | 11152.7 | 7464.7 | 6959.9 |
| 2 | 1 | 3,000 | 134 | 103 | 130 | 6729.8 | 9008.6 | 7117.4 |
| 3 | 1 | 3,000 | 143 | 140 | 132 | 6447.0 | 6686.7 | 6946.0 |

After the fix the row work costs 14 to 23 µs per document at 32 clients,
and the redb commit itself takes 414 and 727 µs per document against main's
407 and 714. One cost remains by design: the locator rows dirty more redb
pages, so each commit writes more bytes. At 32 clients wchar rose from
46.5 KB to 54.7 KB per document; at 1 client, where every command is its own
commit, from 211 KB to 264 KB. Locally that does not show in throughput, as
1-client Hardened is bound by the fsync. The third C3D run will show whether
it does on that disk.

## Third run

The gate ran a third time on 2026-12-05 on the same machine type, C3D:
c3d-standard-8, 8 vCPU, AMD EPYC 9B14, with Amendment 4 in the binary. Standard
c32 throughput was 3.2% below main (6077 against 6280 docs/s), outside main's
0.8% spread; the other Standard criteria held. Hardened still lost 39.7% of its
throughput at 32 clients (2393 against 1443 docs/s) and 33.2% at 1 client (307
against 205), with p99 doubled at 32 clients. Device counters showed why: at 100,000 documents and 32 clients
a Hardened run issued 5.4 device writes per document against main's 2.8, at the
disk's write-IOPS ceiling. Locally, redb's own write calls showed 87% more
separate write extents per document at 32 clients and 58% more at 1 client.
Each synchronous commit dirtied the tail leaf of every locator kind's region,
one leaf for each random idempotency key, and their branch pages.

## Deferred rows

ADR-0420 Amendments 5 and 6 move a Hardened direct commit's locator and
pending-outbox rows off its synchronous commit. The rows go into an immutable
in-memory map published with each committed root, which every reader of those
two tables merges over redb. A background fold writes the oldest rows in
bounded batches behind a `META` fold watermark, as the Standard checkpoint
already does. A reopen re-derives the rows past the watermark from `COMMITS`
and `OUTBOX`; a prune step folds through its range first; a graceful close
folds everything. The proof `a_hardened_reopen_derives_the_rows_past_the_fold_watermark`
kills a real Hardened daemon after acknowledged commits: with re-derivation
skipped, an acknowledged command's retry failed with `InternalDefect`.

Local redb write calls per document, traced with strace, Hardened,
perf-surface base PublishDocument, main `eb927e807` against wp1015 `5555553df`.
Extents are separate contiguous write ranges between two syncs of the redb
file; they do not depend on the disk.

| Round | Clients | Documents | main extents/doc | wp1015 extents/doc | main KB/doc | wp1015 KB/doc |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 1,000 | 17.98 | 18.00 | 91.8 | 92.5 |
| 2 | 1 | 1,000 | 17.98 | 18.00 | 91.8 | 92.5 |
| 1 | 32 | 10,000 | 1.87 | 1.67 | 27.1 | 27.5 |
| 2 | 32 | 10,000 | 2.06 | 1.82 | 28.0 | 27.8 |

Hardened now writes what main writes, within 1% at 1 client and 11% to 12%
fewer extents at 32 clients, where the fold batches rows main wrote one commit
at a time. main also writes its locator snapshot sidecar, which this package
deletes.

## Fourth run

The gate ran a fourth time on 2026-12-05 from 16:27 to 17:33 UTC on the same
machine type, C3D: c3d-standard-8, 8 vCPU, AMD EPYC 9B14. It compared wp1015
`5555553df`, with Amendments 5 and 6, against main `eb927e807`, the branch's
merge base after its rebase. The driver, modes and pass rule were the same, and
a device-counter pass ran first.

**Verdict: Hardened is within 7% of main, from 40% below. Standard c32
throughput misses its gate by 0.05 points.** The third run missed the same
criterion. WP-1015 stays `awaiting_performance_gate`.

The third and fourth runs started shortly after the host booted, with the
host's background jobs still enabled: filesystem trim, scrub, log rotation,
package and snap refresh timers. A snap refresh ran at boot on the day of both
runs. Each pair interleaved main and wp1015, so such noise reached both sides,
but it may have widened main's spread or shifted single runs. Later runs check
first that the host is quiet.

### Gated results

| Criterion | main median [min to max] | wp1015 median [min to max] | main spread | Delta | Result |
|---|---:|---:|---:|---:|---|
| Standard c32 throughput (docs/s) | 6229 [6193 to 6428] | 5991 [5959 to 6205] | 3.77% | −3.82% | **Fail** |
| Standard c32 p50 (ms) | 4.82 [4.69 to 4.86] | 4.81 [4.64 to 4.85] | 3.53% | −0.21% | Pass |
| Standard c32 p99 (ms) | 7.93 [7.42 to 8.03] | 7.89 [7.66 to 8.21] | 7.69% | −0.50% | Pass |
| Standard c1 throughput (docs/s) | 775 [766 to 844] | 767 [752 to 797] | 10.06% | −1.03% | Pass |
| Standard c1 p50 (ms) | 1.27 [1.17 to 1.29] | 1.28 [1.24 to 1.30] | 9.45% | +0.79% | Pass |
| Standard c1 p99 (ms) | 1.58 [1.42 to 1.66] | 1.60 [1.55 to 1.71] | 15.19% | +1.27% | Pass |
| RSS, 2,000,000 against 500,000 commands | | 0.9942 (5-sample means: 1.0110) | | | Pass |
| Sustained run exit and refusals | | exit 0, no refusal | | | Pass |
| Reopen readiness against history | | 32 ms (20,000) against 32 to 60 ms (about 2,100,000) | | | Pass |

The paired Standard c32 deltas were −4.3%, −3.4%, −3.4%, −4.8% and −2.4%.

### Reported metrics

| Metric | main median | wp1015 median | Delta |
|---|---:|---:|---:|
| Standard c32 writer busy (µs/doc) | 140.9 | 141.3 | +0.3% |
| Standard c32 final apply (µs/doc) | 29.5 | 44.7 | +51.5% |
| Standard c1 writer busy (µs/doc) | 389.9 | 398.9 | +2.3% |
| Standard c1 final apply (µs/doc) | 63.7 | 122.5 | +92.3% |
| Hardened c32 throughput (docs/s) | 2500 [2466 to 2511] | 2329 [2307 to 2381] | −6.8% (main spread 1.8%) |
| Hardened c32 p50 / p99 (ms) | 11.79 / 20.24 | 12.53 / 21.51 | +6.3% / +6.3% |
| Hardened c32 writer busy (µs/doc) | 328.4 | 354.8 | +8.0% |
| Hardened c32 commit (µs/doc) | 210.9 | 210.4 | −0.2% |
| Hardened c1 throughput (docs/s) | 323 [305 to 341] | 303 [266 to 317] | −6.2% (main spread 11.1%) |
| Hardened c1 p50 / p99 (ms) | 3.08 / 3.62 | 3.27 / 3.83 | +6.2% / +5.8% |
| Hardened c1 writer busy (µs/doc) | 2664.7 | 2885.5 | +8.3% |

Device writes, Hardened, from the NVMe's own counters:

| Pair | Clients | Documents | main writes/doc | wp1015 writes/doc | main docs/s | wp1015 docs/s |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 32 | 20,000 | 2.18 | 2.07 | 2529 | 2405 |
| 2 | 32 | 20,000 | 2.26 | 2.31 | 2539 | 2405 |
| 1 | 1 | 3,000 | 23.1 | 23.0 | 307 | 289 |
| 2 | 1 | 3,000 | 22.9 | 22.9 | 309 | 304 |

Hardened now issues the device writes main does. Its redb commit costs what
main's does. The remaining 7% is writer time outside the commit, 26 µs per
document at 32 clients.

### Checkpoint time, sustained run and reopen

Checkpoint materialization, three pairs at 300,000 documents: main 16
checkpoints totalling 11,484 to 11,558 ms; wp1015 22 checkpoints totalling
21,354 to 21,544 ms, as in the earlier runs.

The wp1015 daemon ran 2,100,000 documents at 32 clients and exited 0 at
5120 docs/s, p50 4.89 ms, p99 8.76 ms and maximum 847.3 ms. Its RSS ranged
from 495.5 MiB to 546.6 MiB. main failed again, at PublishDocument 663,648
with `StorageUnavailable`, holding 3612.2 MiB at its last sample.

| Store | Commands | Readiness ms (3 reopens) | RSS at readiness (KiB) | `port_activation` µs |
|---|---:|---|---|---|
| wp1015 small | 20,000 | 32, 32, 32 | 42560, 41756, 41468 | 85, 59, 60 |
| wp1015 sustained | about 2,100,000 | 60, 32, 33 | 42120, 42492, 44044 | 63, 64, 75 |
| main small | 20,000 | 795, 1337, 1178 | 138176, 137700, 137832 | 759881, 1301989, 1152643 |
| main sustained (failed run) | about 630,000 | 37877, 35964, 35940 | 3087736, 3351096, 3415904 | 34573137, 35932697, 35906843 |

## Fifth run

The gate ran a fifth time on 2026-12-05 from 20:07 to 21:20 UTC on C3D:
c3d-standard-8, 8 vCPU, AMD EPYC 9B14. It compared wp1015 `c8cabb412` against
main `e8accb508`. wp1015 now sorts each checkpoint batch's locator rows and
inserts them once. Its writer resolves the segment it seeded without a shape
scan. Before this run, the host's trim, scrub, log rotation, package and
tmpfiles timers, unattended upgrades and snap refresh were disabled. Before the
device-counter and perf phases, a check confirmed that only the certificate and
login-cache timers remained, no snap change was in progress, no container ran
and the load average was below 0.5. It passed both times, at loads of 0.36 and
0.33. Main's spread fell to between 0.4% and 2.4%.

**Verdict: every throughput criterion fails.** Standard c32 is 5.0% below main,
against a 1.2% spread, and Hardened c32 is 5.2% below. WP-1015 stays
`awaiting_performance_gate`. Amendment 7 to ADR-0420 is proposed for the
Standard cost.

| Criterion | main median [min to max] | wp1015 median [min to max] | main spread | Delta | Result |
|---|---:|---:|---:|---:|---|
| Standard c32 docs/s | 6351 [6316 to 6393] | 6032 [6008 to 6195] | 1.2% | -5.0% | Fail |
| Standard c32 p50 ms | 4.76 | 4.74 | 1.1% | -0.4% | Pass |
| Standard c32 p99 ms | 7.60 | 7.64 | 2.2% | +0.5% | Pass |
| Standard c1 docs/s | 775 [765 to 783] | 756 [752 to 764] | 2.3% | -2.5% | Fail |
| Standard c1 p50 ms | 1.27 | 1.30 | 2.4% | +2.4% | Pass |
| Standard c1 p99 ms | 1.66 | 1.72 | 9.6% | +3.6% | Pass |
| Hardened c32 docs/s | 2387 [2379 to 2388] | 2264 [2229 to 2271] | 0.4% | -5.2% | Fail |
| Hardened c32 p50 ms | 13.64 | 14.23 | 3.4% | +4.3% | Fail |
| Hardened c32 p99 ms | 20.24 | 21.56 | 0.9% | +6.5% | Fail |
| Hardened c1 docs/s | 310 [306 to 312] | 292 [289 to 298] | 1.9% | -5.8% | Fail |
| Hardened c1 p50 ms | 3.18 | 3.34 | 2.2% | +5.0% | Fail |
| Hardened c1 p99 ms | 4.18 | 4.33 | 8.6% | +3.6% | Pass |

The table shows medians of five interleaved pairs. Reported metrics, wp1015
against main:

| Mode | Writer busy µs/doc | Commit µs/doc | Final apply µs/doc |
|---|---|---|---|
| Standard c32 | 139.1 vs 136.6 | 145.8 vs 134.2 | 43.4 vs 28.6 |
| Standard c1 | 391.6 vs 377.5 | 700.8 vs 675.7 | 121.0 vs 62.6 |
| Hardened c32 | 364.7 vs 342.6 | 221.7 vs 226.9 | none |
| Hardened c1 | 2999.7 vs 2787.9 | 2598.9 vs 2435.8 | none |

Device counters at Standard c32, 100,000 documents, two pairs:

| Build | Device writes | Bytes written | Device write time |
|---|---:|---:|---:|
| main | 24,109 and 23,901 | 2.04 GB | 48.7 s and 49.0 s |
| wp1015 | 24,881 and 25,036 | 2.02 GB | 64.0 s and 65.2 s |

wp1015 wrote equal bytes but took 31% more device time.

Checkpoint materialization at 300,000 documents took 19,954 to 20,168 ms over
22 checkpoints, against 21,354 to 21,544 ms in the fourth run. Main took 11,119
to 11,526 ms over 16.

The wp1015 daemon ran 2,100,000 documents and exited 0 at 5247 docs/s, with
p50 5.00 ms and p99 12.46 ms. Its RSS was 498.5 MiB at 100,000 documents,
538.0 MiB at 500,000 and 553.5 MiB at 2,000,000, a ratio of 1.029. main failed
again at about 627,000 documents, holding 3740 MiB.

| Store | Readiness ms (three reopens) |
|---|---|
| wp1015 small | 32, 32, 32 |
| wp1015 sustained | 46, 32, 33 |
| main small | 796, 1338, 1242 |
| main sustained (failed run) | 37625, 36150, 35734 |

The Hardened writer still spends about 22 µs per document more than main. In
the last local profile, the main remaining cost is the locator point reads,
which open their tables inside the write transaction.

## Sixth run

The gate ran a sixth time from 23:35 on 2026-12-05 to 00:45 UTC on
2026-12-06, on C3D: c3d-standard-8, 8 vCPU, AMD EPYC 9B14. It compared wp1015
`4cd4757a8` against main `fc357f40f`. Three changes were new in this run:

- ADR-0420 Amendment 7 is implemented. A Standard checkpoint stages its locator
  rows in the deferred-rows map. Once the map reaches 524,288 rows, the
  checkpoint folds it, sorted, in its own transaction.
- A Hardened writer reads `COMMAND_LOCATORS` through the root its transaction
  began from.
- The host's quiet-check passed before both measured phases, at load 0.31.

**Verdict: Standard c1 now passes; Standard c32 and Hardened still fail.**
WP-1015 stays `awaiting_performance_gate`.

| Criterion | main median [min to max] | wp1015 median [min to max] | main spread | Delta | Result |
|---|---:|---:|---:|---:|---|
| Standard c32 docs/s | 6287 [6227 to 6377] | 6091 [6058 to 6136] | 2.4% | -3.1% | Fail |
| Standard c32 p50 ms | 4.78 | 4.69 | 2.5% | -1.9% | Pass |
| Standard c32 p99 ms | 7.76 | 7.65 | 3.1% | -1.4% | Pass |
| Standard c1 docs/s | 808 [792 to 821] | 793 [765 to 802] | 3.6% | -1.9% | Pass |
| Standard c1 p50 ms | 1.23 | 1.25 | 4.1% | +1.6% | Pass |
| Standard c1 p99 ms | 1.53 | 1.55 | 3.3% | +1.3% | Pass |
| Hardened c32 docs/s | 2495 [2438 to 2536] | 2395 [2376 to 2411] | 3.9% | -4.0% | Fail |
| Hardened c32 p50 ms | 11.79 | 11.90 | 5.9% | +0.9% | Pass |
| Hardened c32 p99 ms | 20.11 | 21.04 | 3.8% | +4.6% | Fail |
| Hardened c1 docs/s | 329 [324 to 337] | 310 [307 to 315] | 4.0% | -5.8% | Fail |
| Hardened c1 p50 ms | 3.01 | 3.18 | 3.0% | +5.6% | Fail |
| Hardened c1 p99 ms | 3.62 | 3.86 | 9.1% | +6.6% | Pass |

Reported metrics, wp1015 against main:

| Mode | Writer busy µs/doc | Final apply µs/doc |
|---|---|---|
| Standard c32 | 142.7 vs 140.3 | 43.6 vs 29.2 |
| Standard c1 | 392.0 vs 382.6 | 120.4 vs 62.9 |
| Hardened c32 | 342.0 vs 326.9 | none |
| Hardened c1 | 2797.6 vs 2593.6 | none |

At Standard c32 and 100,000 documents, the device now spends less time
writing for wp1015 than for main: 46.4 s and 45.0 s against 50.0 s and 48.8 s.
In the fifth run wp1015 took 31% longer.

Checkpoint materialization at 300,000 documents took 17,740 to 17,774 ms over
22 checkpoints, down from 19,954 to 20,168 ms. Main took 11,531 to 11,757 ms
over 16. The longest single checkpoint is a fold checkpoint, at 2,034 to
2,063 ms against main's 935 to 949 ms.

The sustained run reached 2,100,000 documents and exited 0. It ran at
5203 docs/s, with p50 5.03 ms, p99 8.64 ms and a maximum write latency of
2,022 ms. RSS was 553.3 MiB at 500,000 documents and 532.2 MiB at 2,000,000, a
ratio of 0.96. main failed again at about 625,000 documents, holding
3407 MiB.

Clean reopens took 33 ms, after a first reopen of 320 ms for the small store
and 594 ms for the sustained one. Main took 797 to 1,323 ms for the small store
and 36,118 to 38,325 ms for the sustained one.

### Reopen after a kill with a full map

Amendment 7 bounds the rows a reopen derives by the fold's start, 524,288
rows. To measure the worst case, perf-surface ran Standard at 32 clients and
a wrapper SIGKILLed the daemon when the run ended. Each reopen ran on a fresh
copy of the killed store, timed to its ready line. The map size is estimated
from the closed store: commands in checkpointed segments past the fold
watermark, times its 8.0 locator rows per command. Every reopen also replays
the journal suffix the kill left unmaterialized.

| Host | Build | Documents | Map entries (est.) | Ready ms (three reopens) | RSS at ready (KiB) |
|---|---|---:|---:|---|---|
| C3D | wp1015 | 150,000 | 0, just folded | 8095, 8030, 8001 | 81472, 80812, 81672 |
| C3D | main | 150,000 | none | 13814, 13771, 13865 | 865336, 865196, 864252 |
| C3D | wp1015 | 175,000 | 305,047 | 5483, 5450, 5506 | 97588, 97980, 98088 |
| C3D | wp1015 | 190,000 | 417,247 | 6406, 6402, 6482 | 111180, 111180, 110740 |
| local | wp1015 | 150,000 | 522,574 | 7354, 9300, 6979 | 126300, 126360, 126616 |
| local | before Amendment 7 | 150,000 | none | 7931, 5169, 6345 | 58376, 58856, 58828 |

The local machine was heavily loaded by other work, so its times vary. The
largest map measured, 522,574 entries, cost about 1 s more of store open and
68 MB more RSS at readiness. On C3D, a store killed with a 417,247-entry map
became ready in 6.4 s; main took 13.8 s after a kill at 150,000 documents.

The Standard c32 gap that remains is in the writer's final apply: 43.6 against
29.2 µs per document. Decision 3 stages each segment's locator rows into the
composite overlay one row at a time. The Hardened gap is writer time, 15 to 20
µs per document. The fold checkpoint's 2 s duration also shows up as the
sustained run's maximum write latency.

## Seventh run

The gate ran a seventh time on 2026-12-06 from 19:13 to 19:59 UTC on C3D:
c3d-standard-8, 8 vCPU, AMD EPYC 9B14. It compared wp1015 `249667714` against
main `fc357f40f` (the branch's merge base). Two changes were new since the
sixth run:

- A Standard barrier drain (graceful close, source turn or administration
  barrier) folds the deferred-rows map before it applies the published journal
  suffix (`3dab976b0`).
- A segment's derived `COMMAND_LOCATORS` rows enter the composite overlay as
  one sorted batch (`stage_derived_puts`, `249667714`) rather than one row at a
  time.

The host's quiet-check passed before both measured phases, at loads 0.35 and
0.42, with periodic timers disabled and no secondary SSH login during the run.

### Binary digests (SHA-256)

| Binary | main (`fc357f40f`) | wp1015 (`249667714`) |
|---|---|---|
| `riffdbd`, release profile | `c75e3aba0da199a18c7a68f48ec10cf6d777a2b07fb7c122951ef463e893edf4` | `f32d8165dba65dba0c18ff76455ba749acdb83b30ac21887812047cb725dd803` |
| `riffdbd`, profiling profile | `5a5af68436dc808843bdd40ec72c90e4d52046fbeef938312943b6b23276c2d6` | `4484d58a28695f5099921c584a17800f6c01a1b9b339cd5bff05308abe38733c` |
| `riffdb-perf-surface` driver, release, built from wp1015 | `ae17053bb006f580d08e3aaf661bfaddab525a720cf64701b68fe2644c7d98d4` | (same) |

**Verdict: every ADR-0420 gated criterion passes; Hardened c32 p99 (reported,
not gated) is 5.0% above main against a 2.7% spread.** Standard c32 and c1
throughput, p50 and p99, sustained RSS and exit, and reopen readiness all
satisfy the fixed pass rule. In this run main's five-run Standard c32 spread
widened to 8.0% (5925 in pair 1 and 6042 in pair 5 against 6426 in pair 2);
the paired Standard c32 throughput deltas were +1.0%, -3.1%, -5.6%, -2.2% and
-5.2% (median -3.1%). Hardened c32 and c1 throughput and p50 and Hardened c1
p99 also lie within main's spread.

| Criterion | main median [min to max] | wp1015 median [min to max] | main spread | Delta | Result |
|---|---:|---:|---:|---:|---|
| Standard c32 docs/s | 6275 [5925 to 6426] | 5987 [5726 to 6229] | 8.0% | -4.6% | Pass |
| Standard c32 p50 ms | 4.83 [4.69 to 5.11] | 4.85 [4.59 to 5.09] | 8.7% | +0.4% | Pass |
| Standard c32 p99 ms | 7.79 [7.56 to 8.54] | 7.62 [7.38 to 8.18] | 12.6% | -2.2% | Pass |
| Standard c1 docs/s | 784 [771 to 803] | 775 [721 to 792] | 4.1% | -1.1% | Pass |
| Standard c1 p50 ms | 1.25 [1.23 to 1.28] | 1.27 [1.24 to 1.36] | 4.0% | +1.6% | Pass |
| Standard c1 p99 ms | 1.62 [1.49 to 1.63] | 1.59 [1.57 to 1.93] | 8.6% | -1.9% | Pass |
| Hardened c32 docs/s (reported) | 2455 [2411 to 2621] | 2337 [2298 to 2457] | 8.6% | -4.8% | Pass |
| Hardened c32 p50 ms (reported) | 12.88 [11.27 to 13.60] | 13.73 [11.68 to 14.05] | 18.1% | +6.6% | Pass |
| Hardened c32 p99 ms (reported) | 19.83 [19.46 to 20.00] | 20.82 [20.44 to 21.57] | 2.7% | +5.0% | Fail |
| Hardened c1 docs/s (reported) | 321 [307 to 352] | 309 [290 to 336] | 14.0% | -3.7% | Pass |
| Hardened c1 p50 ms (reported) | 3.09 [2.75 to 3.23] | 3.21 [2.95 to 3.40] | 15.5% | +3.9% | Pass |
| Hardened c1 p99 ms (reported) | 3.83 [3.67 to 4.06] | 3.79 [3.45 to 4.26] | 10.2% | -1.0% | Pass |
| RSS, 2,000,000 against 500,000 commands | | 1.0178 (5-sample means: 1.0328) | | | Pass |
| Sustained run exit and refusals | | exit 0, no refusal | | | Pass |
| Reopen readiness against history | | 322, 33, 33 ms (20,000) against 62, 34, 33 ms (2,074,355) | | | Pass |

Reported metrics, wp1015 against main:

| Mode | Writer busy µs/doc | Commit µs/doc | Final apply µs/doc | Frame bytes B/doc |
|---|---|---|---|---|
| Standard c32 | 140.7 vs 139.0 | 143.3 vs 134.8 | 42.5 vs 28.9 | 5940.9 vs 5939.6 |
| Standard c1 | 393.0 vs 382.5 | 667.6 vs 655.0 | 121.7 vs 63.0 | 6750.3 vs 6750.3 |
| Hardened c32 | 350.4 vs 331.3 | 210.6 vs 216.0 | none | none |
| Hardened c1 | 2813.5 vs 2691.0 | 2419.6 vs 2334.7 | none | none |

With `stage_derived_puts`, Standard c32 `final_apply` fell from 43.6 µs/doc in
the sixth run to 42.5 µs/doc (42.3 to 45.4), and writer busy was +1.2% against
main.

### Every perf run

| profile | clients | pair | revision | docs/s | p50 ms | p99 ms | writer busy µs/doc | commit µs/doc | final apply µs/doc |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|
| Standard | 32 | 1 | main | 5925 | 5.11 | 8.54 | 142.7 | 149.7 | 29.1 |
| Standard | 32 | 1 | wp1015 | 5987 | 4.85 | 7.64 | 142.2 | 143.3 | 42.5 |
| Standard | 32 | 2 | wp1015 | 6229 | 4.59 | 7.55 | 138.7 | 132.7 | 42.3 |
| Standard | 32 | 2 | main | 6426 | 4.69 | 7.56 | 136.6 | 131.0 | 28.8 |
| Standard | 32 | 3 | main | 6275 | 4.83 | 7.79 | 139.0 | 134.8 | 28.9 |
| Standard | 32 | 3 | wp1015 | 5923 | 4.88 | 7.62 | 140.4 | 144.5 | 42.4 |
| Standard | 32 | 4 | wp1015 | 6191 | 4.61 | 7.38 | 140.7 | 132.0 | 42.7 |
| Standard | 32 | 4 | main | 6329 | 4.78 | 7.72 | 137.1 | 131.1 | 28.8 |
| Standard | 32 | 5 | main | 6042 | 4.95 | 8.26 | 140.7 | 135.3 | 29.2 |
| Standard | 32 | 5 | wp1015 | 5726 | 5.09 | 8.18 | 150.4 | 143.7 | 45.4 |
| Standard | 1 | 1 | main | 771 | 1.28 | 1.62 | 381.7 | 682.9 | 62.7 |
| Standard | 1 | 1 | wp1015 | 721 | 1.36 | 1.93 | 401.2 | 746.7 | 123.3 |
| Standard | 1 | 2 | wp1015 | 786 | 1.25 | 1.57 | 388.1 | 662.5 | 119.9 |
| Standard | 1 | 2 | main | 803 | 1.23 | 1.49 | 372.0 | 635.2 | 61.7 |
| Standard | 1 | 3 | main | 788 | 1.25 | 1.63 | 384.5 | 643.0 | 63.1 |
| Standard | 1 | 3 | wp1015 | 765 | 1.29 | 1.66 | 394.6 | 676.1 | 122.0 |
| Standard | 1 | 4 | wp1015 | 792 | 1.24 | 1.57 | 390.7 | 654.8 | 120.3 |
| Standard | 1 | 4 | main | 784 | 1.25 | 1.61 | 382.5 | 656.4 | 63.0 |
| Standard | 1 | 5 | main | 775 | 1.27 | 1.62 | 391.3 | 655.0 | 63.3 |
| Standard | 1 | 5 | wp1015 | 775 | 1.27 | 1.59 | 393.0 | 667.6 | 121.7 |
| Hardened | 32 | 1 | main | 2433 | 13.11 | 20.00 | 334.4 | 218.5 | 0.0 |
| Hardened | 32 | 1 | wp1015 | 2329 | 13.82 | 21.42 | 351.6 | 212.2 | 0.0 |
| Hardened | 32 | 2 | wp1015 | 2337 | 13.73 | 20.82 | 350.4 | 210.6 | 0.0 |
| Hardened | 32 | 2 | main | 2411 | 13.60 | 20.00 | 337.2 | 221.1 | 0.0 |
| Hardened | 32 | 3 | main | 2455 | 12.88 | 19.79 | 331.3 | 216.0 | 0.0 |
| Hardened | 32 | 3 | wp1015 | 2298 | 14.05 | 21.57 | 355.9 | 215.0 | 0.0 |
| Hardened | 32 | 4 | wp1015 | 2385 | 12.61 | 20.70 | 343.6 | 204.4 | 0.0 |
| Hardened | 32 | 4 | main | 2523 | 11.97 | 19.46 | 322.1 | 207.8 | 0.0 |
| Hardened | 32 | 5 | main | 2621 | 11.27 | 19.83 | 311.1 | 195.7 | 0.0 |
| Hardened | 32 | 5 | wp1015 | 2457 | 11.68 | 20.44 | 332.9 | 192.9 | 0.0 |
| Hardened | 1 | 1 | main | 323 | 3.08 | 3.67 | 2661.2 | 2303.8 | 0.0 |
| Hardened | 1 | 1 | wp1015 | 309 | 3.21 | 3.79 | 2813.5 | 2419.6 | 0.0 |
| Hardened | 1 | 2 | wp1015 | 314 | 3.16 | 3.72 | 2765.6 | 2375.6 | 0.0 |
| Hardened | 1 | 2 | main | 318 | 3.11 | 3.83 | 2706.9 | 2349.5 | 0.0 |
| Hardened | 1 | 3 | main | 321 | 3.09 | 3.77 | 2691.0 | 2334.7 | 0.0 |
| Hardened | 1 | 3 | wp1015 | 304 | 3.25 | 3.99 | 2860.2 | 2467.7 | 0.0 |
| Hardened | 1 | 4 | wp1015 | 290 | 3.40 | 4.26 | 2989.3 | 2580.5 | 0.0 |
| Hardened | 1 | 4 | main | 307 | 3.23 | 4.06 | 2797.9 | 2433.6 | 0.0 |
| Hardened | 1 | 5 | main | 352 | 2.75 | 3.97 | 2422.3 | 2070.8 | 0.0 |
| Hardened | 1 | 5 | wp1015 | 336 | 2.95 | 3.45 | 2566.8 | 2176.1 | 0.0 |

### Device writes, checkpoint time, sustained run and reopen

At Standard c32 and 100,000 documents (two pairs), wp1015 issued 23,801 and
23,875 device writes (1.97 and 1.97 GB, 49.0 s and 48.5 s device write time)
against main's 23,979 and 23,911 writes (2.05 and 2.05 GB, 50.2 s and 49.9 s).
At Hardened c32 (20,000 documents), wp1015 issued 2.27 and 2.40 writes per
document against main's 2.35 and 2.33; at Hardened c1 (3,000 documents), both
issued 23.0 writes per document.

Checkpoint materialization at 300,000 documents (three pairs, Standard c32,
profiling-profile daemons) took 17,567.2, 17,604.3 and 17,608.2 ms over 22
checkpoints for wp1015 (maximum single fold checkpoint 2,028.0 to 2,041.7 ms;
5785, 5774 and 5743 docs/s), against main's 11,480.4, 11,492.4 and 11,786.5 ms
over 16 checkpoints (maximum 942.8 to 944.0 ms; 5816, 5778 and 5657 docs/s).

The wp1015 daemon ran 2,100,000 documents at 32 clients and exited 0 with an
empty error stream, `rotation_waits=0` and `checkpoint_rotation_waits=0`. It
averaged 5154 docs/s, p50 5.10 ms, p99 9.05 ms and maximum 2,285.5 ms, with
writer busy 174.3 µs/doc, frame bytes 5941.7 B/doc and final apply 45.2 µs/doc
over 40 rotations and 146,927 group commits. Over 40 active samples (last at
2,074,355 commands), RSS ranged from 508.1 MiB to 588.3 MiB:

| Target (commands) | Nearest sample (commands) | RSS (MiB) | Time since first active sample |
|---:|---:|---:|---:|
| 100,000 | 118,503 | 538.5 | 10 s |
| 250,000 | 229,650 | 550.1 | 30 s |
| 500,000 | 502,327 | 555.6 | 81 s |
| 1,000,000 | 1,022,242 | 574.2 | 181 s |
| 1,500,000 | 1,473,893 | 536.9 | 272 s |
| 2,000,000 | 2,017,485 | 565.5 | 382 s |

The ratio of the sample nearest 2,000,000 to the sample nearest 500,000 is
**1.0178**. The five samples nearest 500,000 (399,347 to 612,748 commands)
average 550.3 MiB, and the five nearest 2,000,000 (1,874,239 to 2,074,355
commands) average 568.4 MiB, a ratio of **1.0328**. main failed again at
PublishDocument 663,104 with `StorageUnavailable`, holding 3,630.4 MiB at its
last sample (656,318 commands).

| Store | Commands | Store size (bytes) | Readiness ms (3 reopens) | RSS at readiness (KiB) | `port_activation` µs |
|---|---:|---:|---|---|---|
| wp1015 small | 20,000 | 410,530,295 | 322, 33, 33 | 53044, 41864, 42312 | 67, 84, 62 |
| wp1015 sustained | 2,074,355 | 20,075,758,071 | 62, 34, 33 | 43080, 43496, 43248 | 73, 66, 93 |
| main small | 20,000 | 419,845,121 | 793, 1292, 1240 | 141380, 142520, 143320 | 763607, 1264957, 1204520 |
| main sustained (failed run) | 656,318 | 6,692,348,797 | 38404, 36643, 36525 | 3333016, 3248884, 3255168 | 35245375, 36605599, 36497586 |

With `3dab976b0` folding the deferred map during the barrier drain, the
sustained store's first reopen fell from 594 ms in the sixth run to 62 ms
(`store_open` 9.3 ms), followed by 34 and 33 ms. After a SIGKILL at 150,000
documents (watermark 132,309, just folded), wp1015 reached readiness in 7,975,
8,059 and 8,009 ms (`82,592` to `82,932 KiB`, `port_activation` 66 to 74 µs),
against main's 13,897, 13,952 and 13,859 ms (`868,980` to `869,652 KiB`,
`port_activation` 6.98 to 7.11 s).

## Eighth run

The gate ran an eighth time on 2026-12-07 from 03:38 to 04:23 UTC on C3D:
c3d-standard-8, 8 vCPU, AMD EPYC 9B14. It compared wp1015 `cb3980879` against
main `fc357f40f` (the branch's merge base). Two groups of changes were new since
the seventh run:

- Standard deferred-row and retention boundary fixes (`e24bc5765`, `cb3980879`):
  online retention folds deferred locator rows up to `checkpoint_head` before
  appending `RetentionPrune` (publishing any pending journal prefix before
  polling a completed checkpoint and charging writer-gate residence into
  `OnlineRetentionPhases`), Standard materializations advance
  `META_COMMAND_ROW_FOLD_WATERMARK` to the materialized head (reading segment
  history stubs from their inline summary), Standard direct commits write their
  derived rows directly to redb, and Standard deferred-row bytes count toward
  the overlay ceiling.
- Writer hot-path optimizations (`d60bbe0db`): `OverlayValue::Inline` stores
  values up to 16 bytes inline without heap allocation or ownership-family
  registration; `CompositeMutationStage::derived` retains only `(table, key)`
  lineage entries; `stage_derived_puts` shares one `OverlayByteSlab` per batch,
  scans prior entries in one divide-and-conquer pass, and joins the sorted
  batch into the AVL overlay in one recursive pass; Hardened direct locator
  reads probe `Stage::staged_point` without re-searching the base `Snapshot`,
  `RunBuilder` stages flat `Vec<Entry>` runs with 8-byte key prefixes and 2:1
  geometric compaction; and `last_command_segment` reads the tail `COMMITS` row
  via `read_command_range_reverse(..., 1)`.

The host's quiet-check passed before both measured phases, at loads 0.37 and
0.41, with periodic timers disabled and no secondary SSH login during the run.

### Binary digests (SHA-256)

| Binary | main (`fc357f40f`) | wp1015 (`cb3980879`) |
|---|---|---|
| `riffdbd`, release profile | `c75e3aba0da199a18c7a68f48ec10cf6d777a2b07fb7c122951ef463e893edf4` | `cef38ce76f27c449e378d3f60ac1fc2ca72947aa0062f1b097a8ef5d3280ec29` |
| `riffdbd`, profiling profile | `5a5af68436dc808843bdd40ec72c90e4d52046fbeef938312943b6b23276c2d6` | `f89bc8b33c1c3fa9e0304a1e1f633d2d2094c0c9acc32151d3b82eb7b0abde74` |
| `riffdb-perf-surface` driver, release, built from wp1015 | `ae17053bb006f580d08e3aaf661bfaddab525a720cf64701b68fe2644c7d98d4` | (same) |

**Verdict: every ADR-0420 gated criterion and every reported Hardened metric
pass.** Standard c32 throughput is within 0.2% of main (6125 against 6135
docs/s, paired deltas -4.0%, +2.5%, -1.9%, -2.6% and +1.6%, median -1.9%), with
lower p50 (-2.2%), lower p99 (-9.1%) and lower writer busy (-2.1%) than main.
Standard c1 throughput, p50 and p99, all six Hardened c32 and c1 metrics,
sustained RSS and exit, and reopen readiness all satisfy the fixed pass rule.

| Criterion | main median [min to max] | wp1015 median [min to max] | main spread | Delta | Result |
|---|---:|---:|---:|---:|---|
| Standard c32 docs/s | 6135 [5429 to 6291] | 6125 [5565 to 6236] | 14.1% | -0.2% | Pass |
| Standard c32 p50 ms | 4.90 [4.82 to 5.55] | 4.79 [4.69 to 5.29] | 14.9% | -2.2% | Pass |
| Standard c32 p99 ms | 8.21 [7.67 to 9.49] | 7.46 [7.39 to 8.56] | 22.2% | -9.1% | Pass |
| Standard c1 docs/s | 793 [732 to 817] | 770 [735 to 831] | 10.7% | -2.9% | Pass |
| Standard c1 p50 ms | 1.24 [1.21 to 1.33] | 1.28 [1.18 to 1.32] | 9.7% | +3.2% | Pass |
| Standard c1 p99 ms | 1.63 [1.55 to 1.92] | 1.69 [1.51 to 1.95] | 22.7% | +3.7% | Pass |
| Hardened c32 docs/s (reported) | 2535 [2443 to 2567] | 2442 [2369 to 2495] | 4.9% | -3.7% | Pass |
| Hardened c32 p50 ms (reported) | 11.71 [11.43 to 12.17] | 11.63 [11.40 to 11.99] | 6.3% | -0.7% | Pass |
| Hardened c32 p99 ms (reported) | 20.48 [19.93 to 21.60] | 21.65 [20.20 to 22.22] | 8.2% | +5.7% | Pass |
| Hardened c1 docs/s (reported) | 325 [308 to 329] | 320 [296 to 334] | 6.5% | -1.5% | Pass |
| Hardened c1 p50 ms (reported) | 3.04 [3.01 to 3.12] | 3.06 [2.95 to 3.29] | 3.6% | +0.7% | Pass |
| Hardened c1 p99 ms (reported) | 3.92 [3.87 to 4.75] | 4.06 [3.86 to 4.75] | 22.4% | +3.6% | Pass |
| RSS, 2,000,000 against 500,000 commands | | 1.0337 (5-sample means: 1.0550) | | | Pass |
| Sustained run exit and refusals | | exit 0, no refusal | | | Pass |
| Reopen readiness against history | | 33, 32, 32 ms (20,000) against 60, 33, 33 ms (2,097,863) | | | Pass |

Reported metrics, wp1015 against main:

| Mode | Writer busy µs/doc | Commit µs/doc | Final apply µs/doc | Frame bytes B/doc |
|---|---|---|---|---|
| Standard c32 | 137.1 vs 140.1 | 128.6 vs 133.4 | 38.9 vs 29.1 | 5942.0 vs 5938.8 |
| Standard c1 | 367.6 vs 387.9 | 655.6 vs 643.8 | 87.2 vs 63.5 | 6750.3 vs 6750.3 |
| Hardened c32 | 337.3 vs 322.7 | 196.4 vs 206.1 | none | none |
| Hardened c1 | 2717.1 vs 2652.2 | 2331.2 vs 2290.7 | none | none |

Compared with the seventh run, Standard c32 `final_apply` fell from 42.5 to
38.9 µs/doc (38.6 to 41.9) and Standard c1 `final_apply` fell from 121.7 to
87.2 µs/doc (-28.3%), bringing Standard writer busy below main at both 32 and
1 client (-2.1% and -5.2%). Hardened c32 writer busy fell from 350.4 to
337.3 µs/doc and Hardened c1 from 2813.5 to 2717.1 µs/doc.

### Every perf run

| profile | clients | pair | revision | docs/s | p50 ms | p99 ms | writer busy µs/doc | commit µs/doc | final apply µs/doc |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|
| Standard | 32 | 1 | main | 6072 | 4.94 | 8.21 | 140.1 | 139.6 | 29.1 |
| Standard | 32 | 1 | wp1015 | 5832 | 5.07 | 8.47 | 139.0 | 140.3 | 39.6 |
| Standard | 32 | 2 | wp1015 | 5565 | 5.29 | 8.56 | 147.6 | 143.9 | 41.9 |
| Standard | 32 | 2 | main | 5429 | 5.55 | 9.49 | 150.3 | 152.8 | 30.2 |
| Standard | 32 | 3 | main | 6278 | 4.82 | 7.73 | 139.2 | 129.9 | 29.0 |
| Standard | 32 | 3 | wp1015 | 6161 | 4.74 | 7.44 | 137.0 | 126.2 | 38.9 |
| Standard | 32 | 4 | wp1015 | 6125 | 4.79 | 7.46 | 137.1 | 128.6 | 38.8 |
| Standard | 32 | 4 | main | 6291 | 4.82 | 7.67 | 139.1 | 128.6 | 28.9 |
| Standard | 32 | 5 | main | 6135 | 4.90 | 8.28 | 140.9 | 133.4 | 29.5 |
| Standard | 32 | 5 | wp1015 | 6236 | 4.69 | 7.39 | 136.6 | 128.6 | 38.6 |
| Standard | 1 | 1 | main | 758 | 1.28 | 1.85 | 392.9 | 691.8 | 63.5 |
| Standard | 1 | 1 | wp1015 | 742 | 1.31 | 1.95 | 376.8 | 692.7 | 89.3 |
| Standard | 1 | 2 | wp1015 | 735 | 1.32 | 1.92 | 381.3 | 690.4 | 90.2 |
| Standard | 1 | 2 | main | 732 | 1.33 | 1.92 | 409.1 | 701.0 | 65.7 |
| Standard | 1 | 3 | main | 817 | 1.21 | 1.55 | 383.4 | 608.8 | 63.4 |
| Standard | 1 | 3 | wp1015 | 831 | 1.18 | 1.51 | 356.8 | 597.9 | 85.7 |
| Standard | 1 | 4 | wp1015 | 828 | 1.19 | 1.56 | 355.8 | 603.2 | 85.6 |
| Standard | 1 | 4 | main | 793 | 1.24 | 1.63 | 387.9 | 630.0 | 63.9 |
| Standard | 1 | 5 | main | 795 | 1.24 | 1.60 | 374.1 | 643.8 | 62.1 |
| Standard | 1 | 5 | wp1015 | 770 | 1.28 | 1.69 | 367.6 | 655.6 | 87.2 |
| Hardened | 32 | 1 | main | 2443 | 12.17 | 21.60 | 336.9 | 216.1 | 0.0 |
| Hardened | 32 | 1 | wp1015 | 2383 | 11.92 | 21.87 | 345.6 | 202.2 | 0.0 |
| Hardened | 32 | 2 | wp1015 | 2369 | 11.99 | 22.22 | 349.2 | 204.9 | 0.0 |
| Hardened | 32 | 2 | main | 2485 | 11.77 | 20.85 | 329.4 | 209.8 | 0.0 |
| Hardened | 32 | 3 | main | 2567 | 11.43 | 19.93 | 318.0 | 201.6 | 0.0 |
| Hardened | 32 | 3 | wp1015 | 2495 | 11.40 | 20.20 | 327.3 | 190.4 | 0.0 |
| Hardened | 32 | 4 | wp1015 | 2442 | 11.61 | 21.65 | 337.3 | 196.4 | 0.0 |
| Hardened | 32 | 4 | main | 2542 | 11.71 | 20.48 | 322.3 | 203.1 | 0.0 |
| Hardened | 32 | 5 | main | 2535 | 11.62 | 20.15 | 322.7 | 206.1 | 0.0 |
| Hardened | 32 | 5 | wp1015 | 2451 | 11.63 | 21.06 | 334.9 | 195.4 | 0.0 |
| Hardened | 1 | 1 | main | 308 | 3.12 | 4.75 | 2739.4 | 2350.9 | 0.0 |
| Hardened | 1 | 1 | wp1015 | 296 | 3.29 | 4.75 | 2878.2 | 2454.2 | 0.0 |
| Hardened | 1 | 2 | wp1015 | 320 | 3.06 | 4.06 | 2717.1 | 2331.2 | 0.0 |
| Hardened | 1 | 2 | main | 325 | 3.04 | 3.92 | 2652.2 | 2302.0 | 0.0 |
| Hardened | 1 | 3 | main | 329 | 3.01 | 3.87 | 2619.5 | 2266.3 | 0.0 |
| Hardened | 1 | 3 | wp1015 | 331 | 2.98 | 3.86 | 2609.4 | 2221.4 | 0.0 |
| Hardened | 1 | 4 | wp1015 | 334 | 2.95 | 3.90 | 2565.2 | 2173.0 | 0.0 |
| Hardened | 1 | 4 | main | 327 | 3.02 | 3.92 | 2602.3 | 2240.8 | 0.0 |
| Hardened | 1 | 5 | main | 320 | 3.06 | 4.26 | 2658.1 | 2290.7 | 0.0 |
| Hardened | 1 | 5 | wp1015 | 311 | 3.16 | 4.22 | 2761.2 | 2357.9 | 0.0 |

### Device writes, checkpoint time, sustained run and reopen

At Standard c32 and 100,000 documents (two pairs), wp1015 issued 24,157 and
24,003 device writes (2.01 and 2.01 GB, 46.3 s and 48.7 s device write time)
against main's 24,264 and 24,041 writes (2.10 and 2.09 GB, 47.1 s and 49.0 s).
At Hardened c32 (20,000 documents), wp1015 issued 2.31 and 2.15 writes per
document against main's 2.24 and 2.25; at Hardened c1 (3,000 documents), both
issued 22.9 to 23.0 writes per document.

Checkpoint materialization at 300,000 documents (three pairs, Standard c32,
profiling-profile daemons) took 17,651.6, 17,555.9 and 17,658.0 ms over 28
checkpoints for wp1015 (maximum single fold checkpoint 1,756.9 to 1,765.8 ms,
down from 2,028.0 to 2,041.7 ms in the seventh run; 5781, 5906 and 5831 docs/s),
against main's 11,637.6, 11,572.6 and 11,396.8 ms over 16 checkpoints (maximum
938.3 to 946.1 ms; 5451, 5686 and 5726 docs/s).

The wp1015 daemon ran 2,100,000 documents at 32 clients and exited 0 with an
empty error stream, `rotation_waits=0` and `checkpoint_rotation_waits=0`. It
averaged 5339 docs/s, p50 4.98 ms, p99 9.41 ms and maximum 1,895.8 ms, with
writer busy 166.1 µs/doc, frame bytes 5944.5 B/doc and final apply 39.8 µs/doc
over 40 rotations and 153,588 group commits. Over 39 active samples (59,684 to
2,097,863 commands), RSS ranged from 425.8 MiB to 489.9 MiB (down from 508.1 to
588.3 MiB in the seventh run):

| Target (commands) | Nearest sample (commands) | RSS (MiB) | Time since first active sample |
|---:|---:|---:|---:|
| 100,000 | 119,551 | 481.8 | 10 s |
| 250,000 | 234,967 | 469.6 | 31 s |
| 500,000 | 516,391 | 473.9 | 81 s |
| 1,000,000 | 1,003,099 | 435.8 | 171 s |
| 1,500,000 | 1,473,390 | 464.1 | 262 s |
| 2,000,000 | 1,992,761 | 489.9 | 362 s |

The ratio of the sample nearest 2,000,000 to the sample nearest 500,000 is
**1.0337**. The five samples nearest 500,000 (409,272 to 631,225 commands)
average 449.2 MiB, and the five nearest 2,000,000 (1,890,030 to 2,097,863
commands) average 473.9 MiB, a ratio of **1.0550**. main failed again at
PublishDocument 662,080 with `StorageUnavailable`, holding 3,746.5 MiB at its
last sample (627,650 commands).

| Store | Commands | Store size (bytes) | Readiness ms (3 reopens) | RSS at readiness (KiB) | `port_activation` µs |
|---|---:|---:|---|---|---|
| wp1015 small | 20,000 | 410,530,295 | 33, 32, 32 | 42036, 41820, 42100 | 63, 68, 63 |
| wp1015 sustained | 2,097,863 | 20,310,856,183 | 60, 33, 33 | 42860, 44096, 43744 | 67, 64, 64 |
| main small | 20,000 | 419,852,641 | 794, 1397, 1266 | 138576, 136388, 136360 | 764884, 1364668, 1238809 |
| main sustained (failed run) | 627,650 | 6,692,508,365 | 38078, 36014, 35942 | 3078448, 3386684, 3386180 | 34813107, 35978577, 35901438 |

With `e24bc5765` advancing `META_COMMAND_ROW_FOLD_WATERMARK` on Standard barrier
drains, the small store's first reopen fell from 322 ms in the seventh run to
33 ms (`store_open` 3.2 ms), matching the 60, 33 and 33 ms readiness of the
2,097,863-command store (`store_open` 2.6 to 2.9 ms). After a SIGKILL at 150,000
documents near the 524,288-entry deferred-map bound (watermark 70,381, ~515,798
estimated map entries), wp1015 reached readiness in 9,724, 9,872 and 9,754 ms
(`138,060` to `138,672 KiB`, `port_activation` 64 to 65 µs), against main's
13,891, 13,766 and 13,878 ms (`866,036` to `866,532 KiB`, `port_activation`
6.94 to 7.03 s).
