# WP-1015 Command Locators: C3D Gate and 2,000,000-Command Run (2026-12)

This page records the ADR-0420 performance gate for WP-1015, which moves command
locators from the in-memory `NativeLocatorPool` into the redb `COMMAND_LOCATORS`
table. Every run of the gate is listed. None was repeated or dropped.

**Verdict: the gate does not hold.** Standard throughput at 32 clients is 11.0%
below main, outside main's 8.9% spread. Readiness after reopen also grows with
history: 48 ms for a 20,000-command store against 392 ms for the 2,089,026-command
store. The other gated criteria hold: Standard p50 and p99 at 32 clients,
Standard throughput, p50 and p99 at 1 client, and flat RSS across the sustained
run with no refusal. WP-1015 stays `awaiting_performance_gate`.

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
