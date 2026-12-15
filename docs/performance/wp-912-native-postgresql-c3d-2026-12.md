# PostgreSQL 18.6 on the host and in Docker, C3D, 14 December 2026

> **Post-rebase update:** After rebasing `WP-912` onto `d58f31744` (which adds multi-page `StreamQuery` transport from `WP-1042`, `WP-1040`–`WP-1041` optimizations, and the 4 KiB-aligned journal sentinel / allocation-free request span changes), three consecutive full native PostgreSQL 18.7 runs on the same C3D hardware (`8 vCPU, AMD EPYC 9B14`) are recorded in [Post-rebase verification on native PostgreSQL 18.7](#post-rebase-verification-on-native-postgresql-187-c59c3c2df) below.

**Running both servers natively changed the throughput ranking.** With 32 workers, native PostgreSQL minimal served 13,205.5 queries per second, the public RiffDB client served 11,561.5 and native PostgreSQL safe-app served 11,077.5. PostgreSQL minimal led RiffDB by 14.2% using those medians. RiffDB led safe-app by 4.4% and finished ahead in three of the four runs. Their median p99 latencies were close at 9.59 ms for RiffDB and 9.52 ms for safe-app. PostgreSQL minimal recorded 8.70 ms.

At one and eight workers, both native PostgreSQL profiles served more requests per second than public RiffDB. For individual queries, RiffDB had the lowest median p50 for fuzzy text and hybrid reciprocal rank fusion. Native PostgreSQL minimal had the lowest median p50 for the other five reads.

Across four pairs at 32 workers, moving PostgreSQL from Docker to the host increased throughput by a median **24.0% for minimal** and **32.7% for safe-app**. RiffDB ran on the host throughout and its median paired change was −3.4%. These percentages describe this machine and workload. They include network and runtime differences between the two setups.

## Throughput by worker count

Each row uses the four runs in that PostgreSQL configuration. RiffDB ran natively every time. All values are median queries per second (QPS).

| Workers | PostgreSQL setup | Public gRPC | PG minimal | PG safe-app | RiffDB in process |
|---:|---|---:|---:|---:|---:|
| 1 | Native | 1964 | 2704 | 2284 | 17683 |
| 1 | Docker | 1966.5 | 2319 | 1717.5 | 17633.5 |
| 8 | Native | 8781 | 13880.5 | 12332.5 | 91465.5 |
| 8 | Docker | 9018.5 | 8647.5 | 6508.5 | 90551.5 |
| 32 | Native | 11561.5 | 13205.5 | 11077.5 | 125237 |
| 32 | Docker | 11945.5 | 10658 | 8356.5 | 131246.5 |

## Effect of the PostgreSQL setup

The change in each pair is native QPS divided by Docker QPS, minus one. Positive values mean higher throughput for native PostgreSQL. The last column gives the median of those four changes. This can differ from the change between the two medians above.

| Workload or workers | Profile | Pair 1 | Pair 2 | Pair 3 | Pair 4 | Median change |
|---|---|---:|---:|---:|---:|---:|
| Four cursor pages | PG minimal | +7.4% | +117.5% | +111.1% | +66.5% | +88.8% |
| Four cursor pages | PG safe-app | +22.9% | +59.1% | +77.2% | +67.4% | +63.2% |
| Fuzzy text | PG minimal | +3.5% | +24.0% | +19.2% | +9.6% | +14.4% |
| Fuzzy text | PG safe-app | +5.8% | +21.0% | +26.8% | +16.5% | +18.7% |
| Regex | PG minimal | -3.7% | +44.5% | +23.6% | +59.4% | +34.0% |
| Regex | PG safe-app | +5.1% | +33.3% | +43.6% | +40.1% | +36.7% |
| Nearest join | PG minimal | +17.6% | +87.1% | +40.8% | +47.9% | +44.4% |
| Nearest join | PG safe-app | +30.5% | +107.3% | +67.4% | +62.2% | +64.8% |
| Hybrid RRF | PG minimal | +9.3% | +21.6% | +11.0% | +10.3% | +10.6% |
| Hybrid RRF | PG safe-app | +18.2% | +34.2% | +20.7% | +20.3% | +20.5% |
| Wide page | PG minimal | +15.8% | +48.0% | +19.3% | +26.1% | +22.7% |
| Wide page | PG safe-app | +37.2% | +76.5% | +76.9% | +53.2% | +64.9% |
| Joined ordering | PG minimal | +10.3% | +47.1% | +24.8% | +31.9% | +28.3% |
| Joined ordering | PG safe-app | +23.9% | +81.4% | +84.6% | +51.7% | +66.5% |
| 1 | PG minimal | +15.9% | +27.9% | +11.2% | +17.1% | +16.5% |
| 1 | PG safe-app | +26.3% | +24.2% | +36.1% | +34.6% | +30.5% |
| 1 | RiffDB control | -5.5% | +4.1% | +5.5% | -4.6% | -0.2% |
| 8 | PG minimal | +29.2% | +64.8% | +49.7% | +63.2% | +56.5% |
| 8 | PG safe-app | +39.4% | +94.3% | +87.3% | +92.6% | +89.9% |
| 8 | RiffDB control | -5.4% | -1.6% | -4.0% | -0.1% | -2.8% |
| 32 | PG minimal | +21.4% | +23.1% | +24.9% | +28.3% | +24.0% |
| 32 | PG safe-app | +28.7% | +38.3% | +34.3% | +31.1% | +32.7% |
| 32 | RiffDB control | -2.4% | -4.2% | -3.9% | -2.8% | -3.4% |

## Latencies and repeated measurements

Each latency is a median of four run statistics in microseconds. QPS by run follows pair order. Each full run has 200 measured reads per single-workload row and 100 measured operations per worker in the mix.

### Single reads

| Workload or workers | PG setup | Path | p50 | p95 | p99 | Mean | Median QPS | QPS by run |
|---|---|---|---:|---:|---:|---:|---:|---|
| Four cursor pages | Native | Public gRPC | 1183.5 | 1267.5 | 1315 | 1151.5 | 867 | 873 / 851 / 911 / 861 |
| Four cursor pages | Native | PG minimal | 240 | 265.5 | 289 | 243.5 | 4086 | 2649 / 4115 / 4057 / 4134 |
| Four cursor pages | Native | PG safe-app | 367.5 | 394 | 408 | 369.5 | 2789.5 | 2280 / 2251 / 3321 / 3299 |
| Four cursor pages | Native | In process | 41.5 | 47.5 | 56.5 | 42 | 23323 | 23320 / 23554 / 23326 / 23140 |
| Four cursor pages | Docker | Public gRPC | 1164 | 1295.5 | 1309 | 1146 | 871.5 | 881 / 877 / 866 / 782 |
| Four cursor pages | Docker | PG minimal | 462.5 | 494.5 | 518 | 461.5 | 2194.5 | 2467 / 1892 / 1922 / 2483 |
| Four cursor pages | Docker | PG safe-app | 531.5 | 621 | 650.5 | 535 | 1864.5 | 1855 / 1415 / 1874 / 1971 |
| Four cursor pages | Docker | In process | 42 | 48 | 54 | 42 | 23325.5 | 23199 / 23452 / 23457 / 22629 |
| Fuzzy text | Native | Public gRPC | 303.5 | 342 | 361 | 307 | 3248 | 3330 / 3166 / 3085 / 3547 |
| Fuzzy text | Native | PG minimal | 438.5 | 455.5 | 470.5 | 439.5 | 2269.5 | 2112 / 2311 / 2280 / 2259 |
| Fuzzy text | Native | PG safe-app | 544 | 570.5 | 580.5 | 545.5 | 1833.5 | 1742 / 1742 / 1942 / 1925 |
| Fuzzy text | Native | In process | 50 | 57.5 | 63 | 50.5 | 19499 | 19419 / 19579 / 19656 / 19166 |
| Fuzzy text | Docker | Public gRPC | 294.5 | 329.5 | 344.5 | 296 | 3367 | 3418 / 3382 / 3352 / 3086 |
| Fuzzy text | Docker | PG minimal | 504.5 | 531.5 | 548 | 505.5 | 1976.5 | 2041 / 1864 / 1912 / 2062 |
| Fuzzy text | Docker | PG safe-app | 620 | 675 | 696 | 629 | 1588.5 | 1646 / 1440 / 1531 / 1653 |
| Fuzzy text | Docker | In process | 50 | 57.5 | 61.5 | 50.5 | 19453 | 19590 / 18948 / 19316 / 19644 |
| Regex | Native | Public gRPC | 379.5 | 414 | 428.5 | 381 | 2617 | 2588 / 2646 / 2556 / 2831 |
| Regex | Native | PG minimal | 186 | 203.5 | 215 | 188.5 | 5284.5 | 4111 / 5375 / 5213 / 5356 |
| Regex | Native | PG safe-app | 288 | 322 | 342 | 295 | 3416 | 3048 / 2999 / 3900 / 3784 |
| Regex | Native | In process | 36.5 | 41.5 | 46 | 37 | 26437.5 | 26455 / 26420 / 26723 / 26360 |
| Regex | Docker | Public gRPC | 402.5 | 437 | 453 | 405.5 | 2463.5 | 2375 / 2628 / 2366 / 2552 |
| Regex | Docker | PG minimal | 254.5 | 295 | 307 | 252 | 3969 | 4267 / 3720 / 4218 / 3361 |
| Regex | Docker | PG safe-app | 366.5 | 397 | 425 | 368 | 2707.5 | 2901 / 2249 / 2715 / 2700 |
| Regex | Docker | In process | 36.5 | 41.5 | 47.5 | 37 | 26483 | 24940 / 26518 / 26659 / 26448 |
| Nearest join | Native | Public gRPC | 498.5 | 525.5 | 541.5 | 500.5 | 1994 | 1996 / 1992 / 1992 / 2041 |
| Nearest join | Native | PG minimal | 114 | 130 | 138 | 115.5 | 8577.5 | 6009 / 8722 / 8490 / 8665 |
| Nearest join | Native | PG safe-app | 177 | 199 | 213.5 | 180 | 5513.5 | 4004 / 5637 / 5451 / 5576 |
| Nearest join | Native | In process | 50 | 56.5 | 59.5 | 50 | 19550 | 19554 / 19780 / 19546 / 19278 |
| Nearest join | Docker | Public gRPC | 522.5 | 561 | 572.5 | 523.5 | 1908.5 | 1849 / 1999 / 1840 / 1968 |
| Nearest join | Docker | PG minimal | 179 | 213.5 | 229.5 | 182.5 | 5483.5 | 5108 / 4661 / 6028 / 5859 |
| Nearest join | Docker | PG safe-app | 318.5 | 342.5 | 359 | 315.5 | 3162 | 3068 / 2719 / 3256 / 3437 |
| Nearest join | Docker | In process | 50 | 57 | 60 | 50 | 19541.5 | 19751 / 19453 / 19516 / 19567 |
| Hybrid RRF | Native | Public gRPC | 321.5 | 353.5 | 377.5 | 324 | 3076 | 3058 / 2997 / 3094 / 3182 |
| Hybrid RRF | Native | PG minimal | 503.5 | 518.5 | 534 | 501.5 | 1990 | 1849 / 2019 / 1991 / 1989 |
| Hybrid RRF | Native | PG safe-app | 580 | 612 | 667 | 581.5 | 1716 | 1550 / 1739 / 1711 / 1721 |
| Hybrid RRF | Native | In process | 49 | 56.5 | 59.5 | 50 | 19655.5 | 19671 / 19600 / 19859 / 19640 |
| Hybrid RRF | Docker | Public gRPC | 339.5 | 376 | 404.5 | 341 | 2921 | 2963 / 3034 / 2665 / 2879 |
| Hybrid RRF | Docker | PG minimal | 575.5 | 599.5 | 624 | 573 | 1743 | 1692 / 1661 / 1794 / 1803 |
| Hybrid RRF | Docker | PG safe-app | 733 | 762.5 | 789 | 732.5 | 1364.5 | 1311 / 1296 / 1418 / 1431 |
| Hybrid RRF | Docker | In process | 49 | 56 | 59.5 | 49.5 | 19733.5 | 19563 / 19811 / 19904 / 19656 |
| Wide page | Native | Public gRPC | 317 | 364.5 | 373 | 321 | 3106.5 | 3037 / 2875 / 3186 / 3176 |
| Wide page | Native | PG minimal | 136.5 | 153.5 | 170.5 | 137.5 | 7223.5 | 5886 / 7408 / 7039 / 7416 |
| Wide page | Native | PG safe-app | 203 | 225.5 | 236 | 204.5 | 4863.5 | 4054 / 4952 / 4775 / 4964 |
| Wide page | Native | In process | 12 | 12 | 20.5 | 12 | 79235 | 77609 / 80710 / 77760 / 80710 |
| Wide page | Docker | Public gRPC | 350.5 | 380 | 390.5 | 351.5 | 2839 | 2852 / 3113 / 2672 / 2826 |
| Wide page | Docker | PG minimal | 182 | 211.5 | 237.5 | 182.5 | 5481.5 | 5084 / 5005 / 5898 / 5879 |
| Wide page | Docker | PG safe-app | 347.5 | 370.5 | 378 | 346 | 2879.5 | 2954 / 2805 / 2699 / 3240 |
| Wide page | Docker | In process | 12 | 13 | 19.5 | 12 | 79239 | 78431 / 79176 / 80580 / 79302 |
| Joined ordering | Native | Public gRPC | 298.5 | 347 | 358.5 | 302 | 3299.5 | 3333 / 3092 / 3422 / 3266 |
| Joined ordering | Native | PG minimal | 166 | 186 | 199.5 | 169 | 5890 | 4275 / 5993 / 5882 / 5898 |
| Joined ordering | Native | PG safe-app | 234.5 | 260 | 289.5 | 239.5 | 4160.5 | 3161 / 4264 / 4153 / 4168 |
| Joined ordering | Native | In process | 57 | 65 | 68 | 57 | 17168 | 17041 / 17135 / 17201 / 17213 |
| Joined ordering | Docker | Public gRPC | 304 | 337.5 | 354 | 306.5 | 3250.5 | 3227 / 3420 / 3262 / 3239 |
| Joined ordering | Docker | PG minimal | 232.5 | 263.5 | 275.5 | 233.5 | 4274 | 3877 / 4075 / 4713 / 4473 |
| Joined ordering | Docker | PG safe-app | 404 | 437.5 | 444.5 | 407.5 | 2451 | 2551 / 2351 / 2250 / 2748 |
| Joined ordering | Docker | In process | 57 | 65.5 | 71.5 | 58 | 17014.5 | 16985 / 17005 / 17149 / 17024 |

### Seven-read mix by worker count

| Workload or workers | PG setup | Path | p50 | p95 | p99 | Mean | Median QPS | QPS by run |
|---|---|---|---:|---:|---:|---:|---:|---|
| 1 | Native | Public gRPC | 375 | 1167 | 1222.5 | 508 | 1964 | 1927 / 1967 / 1998 / 1961 |
| 1 | Native | PG minimal | 271.5 | 1047 | 1279.5 | 368.5 | 2704 | 2738 / 2750 / 2670 / 2664 |
| 1 | Native | PG safe-app | 327.5 | 1122 | 1346 | 437 | 2284 | 2317 / 2168 / 2295 / 2273 |
| 1 | Native | In process | 54.5 | 78.5 | 142.5 | 55.5 | 17683 | 17605 / 17761 / 17841 / 17316 |
| 1 | Docker | Public gRPC | 375.5 | 1158.5 | 1191.5 | 508 | 1966.5 | 2040 / 1889 / 1893 / 2056 |
| 1 | Docker | PG minimal | 431.5 | 1105.5 | 1344 | 430 | 2319 | 2363 / 2150 / 2401 / 2275 |
| 1 | Docker | PG safe-app | 547 | 1254 | 1473.5 | 581.5 | 1717.5 | 1834 / 1746 / 1686 / 1689 |
| 1 | Docker | In process | 54.5 | 81.5 | 138 | 55.5 | 17633.5 | 17430 / 17702 / 17565 / 18125 |
| 8 | Native | Public gRPC | 673.5 | 2271 | 2759.5 | 891 | 8781 | 8597 / 8813 / 8749 / 8946 |
| 8 | Native | PG minimal | 389.5 | 1584.5 | 2001.5 | 564.5 | 13880.5 | 11267 / 14127 / 13802 / 13959 |
| 8 | Native | PG safe-app | 457.5 | 1664 | 2106 | 639.5 | 12332.5 | 9199 / 12333 / 12332 / 12389 |
| 8 | Native | In process | 86.5 | 124.5 | 139 | 84 | 91465.5 | 91188 / 91743 / 90898 / 92378 |
| 8 | Docker | Public gRPC | 655 | 2217.5 | 2670 | 861.5 | 9018.5 | 9084 / 8953 / 9110 / 8951 |
| 8 | Docker | PG minimal | 786 | 1900 | 2560 | 865.5 | 8647.5 | 8721 / 8574 / 9221 / 8552 |
| 8 | Docker | PG safe-app | 1102.5 | 2193.5 | 2928 | 1188.5 | 6508.5 | 6599 / 6347 / 6585 / 6432 |
| 8 | Docker | In process | 87 | 123.5 | 142 | 84.5 | 90551.5 | 92571 / 91648 / 89455 / 63281 |
| 32 | Native | Public gRPC | 2001 | 7778 | 9593.5 | 2685 | 11561.5 | 11648 / 11381 / 11505 / 11618 |
| 32 | Native | PG minimal | 1668 | 5634.5 | 8701 | 2134.5 | 13205.5 | 12883 / 13265 / 13146 / 13736 |
| 32 | Native | PG safe-app | 2093.5 | 6223 | 9524 | 2571.5 | 11077.5 | 11004 / 11543 / 11151 / 10969 |
| 32 | Native | In process | 85.5 | 123 | 2119 | 125.5 | 125237 | 140975 / 96365 / 109499 / 185485 |
| 32 | Docker | Public gRPC | 1932 | 7578 | 9500.5 | 2620.5 | 11945.5 | 11937 / 11875 / 11977 / 11954 |
| 32 | Docker | PG minimal | 2037 | 6941.5 | 12697 | 2705 | 10658 | 10614 / 10775 / 10526 / 10702 |
| 32 | Docker | PG safe-app | 3004 | 7760.5 | 12348.5 | 3554 | 8356.5 | 8549 / 8345 / 8304 / 8368 |
| 32 | Docker | In process | 87 | 125.5 | 2615.5 | 133.5 | 131246.5 | 127044 / 191685 / 100137 / 135449 |

### In-process nearest joins in the mix

| Workers | PG setup | HNSW by run | Exact by run |
|---:|---|---|---|
| 1 | Native | 14 / 14 / 14 / 14 | 0 / 0 / 0 / 0 |
| 1 | Docker | 14 / 14 / 14 / 14 | 0 / 0 / 0 / 0 |
| 8 | Native | 109 / 111 / 108 / 107 | 5 / 3 / 6 / 7 |
| 8 | Docker | 107 / 112 / 112 / 112 | 7 / 2 / 2 / 2 |
| 32 | Native | 439 / 430 / 442 / 439 | 19 / 28 / 16 / 19 |
| 32 | Docker | 445 / 447 / 441 / 435 | 13 / 11 / 17 / 23 |

## How to interpret the comparison

The [first C3D run](wp-912-saas-query-bench-c3d-2026-12.md) used Docker for PostgreSQL and a native process for RiffDB. Its results remain separate. This comparison measures both PostgreSQL setups during one subsequent boot of the same VM. Use the **native rows** when comparing two databases running directly on the host.

The PostgreSQL server executable was byte-identical across modes. In native mode a regular user launched it on the host with the required libraries in a private directory. In Docker it used the image runtime, a local database volume and a port published on loopback. Both clients used TCP. RiffDB ran directly on the host in every trial and used loopback gRPC for public calls. Each advanced query path ran separately. The two databases did not race to serve the same requests.

The measured change includes the Docker network path, filesystem layout and differences between host and image runtime libraries. These trials cannot isolate a single cause or establish a universal Docker penalty. The RiffDB control rows show how much public-client throughput varied when its own configuration stayed fixed. Four pairs describe this small corpus on one host. They provide no release qualification.

## Method and checks

- Eight AMD EPYC 9B14 vCPUs, one NUMA node, 32 GiB provisioned memory, Ubuntu 26.04.1 LTS, ext4 and one 750 GB balanced persistent disk. The guest reported SHA-2, AES, carry-less multiply and SSE4.2 support.
- Reused the clean release builds from `b1ee95ff61249b67066f64426e56820c816a5462` with Rust 1.99.1 for `x86_64-unknown-linux-gnu`. Both lockfiles and both executables matched their original SHA-256 hashes before and after each trial. The comparison launcher provisions the database outside the timed path. It leaves the measured Rust code unchanged.
- PostgreSQL 18.6 in both modes with UTF-8 encoding, `C.UTF-8` collation and character classification, UTC, 256 MiB shared buffers, **4 MiB work memory**, 128 connections, JIT and page checksums enabled. Fsync, full-page writes and synchronous commit were on. Both used `fdatasync`, `pg_trgm` 1.6 and `fuzzystrmatch` 1.2. The script recorded these settings from the live server. The settings files matched across all trials.
- Every trial used fresh databases. One native setup attempt failed before timing because a path contained a parent-directory component. After correcting the path, one smoke run in each mode passed. The eight full runs followed in four pairs. Native went first in pairs 1 and 4, Docker first in pairs 2 and 3. All eight full runs are included. The smoke runs are excluded.
- Each full run passed 20 analytics, six write and saga, and seven ordered query checks. The [original workload description](wp-912-saas-query-bench-c3d-2026-12.md#what-was-checked) specifies the data, contract, features, durability and expected rows. It includes 128 tasks and vectors, 128 documents, 64 log lines, 16 spans and 32 runs with 102 attributes. PostgreSQL uses exact vector distance. Only the dedicated in-process nearest measurement requires confirmed HNSW. The public API does not expose routing.
- After 24 warmups each single read was measured 200 times. The concurrent mix ran at 1, 8 and 32 workers with two warmups each, then a barrier and 100 reads per worker in rotation. A four-page scan counts as one operation. Both comparisons reuse the same PostgreSQL measurements for the public and in-process paths within each trial.

## Reproduce the paired run

Use a dedicated Linux benchmark host, a local `postgres:18` image, and native PostgreSQL 18 tools from the same build. The comparison launcher checks the server executable digest in Docker mode. Both modes use trust authentication on an isolated machine. Keep other users and workloads off the host. Use the same disk for the temporary database root and Docker volumes. Leave the external database override unset.

The original guest lacked native PostgreSQL. To run the matching build directly, we staged its server, tools, share files and missing libraries from the existing image without installing a system service. The following extraction is specific to the x86-64 Debian PostgreSQL 18.6 image and the Ubuntu guest. Adjust the runtime library list for other distributions and verify the executable hash and dependencies before measuring.

```bash
set -euo pipefail
umask 077
export PG_IMAGE=$(docker image inspect --format '{{.Id}}' postgres:18)
pg=$(mktemp -d)
mkdir "$pg/libs"
docker run --pull=never --rm --network none "$PG_IMAGE" \
    tar -C / -cf - usr/lib/postgresql/18 usr/share/postgresql/18 \
    usr/share/postgresql/postgresql.conf.sample |
    tar --no-same-owner -xf - -C "$pg"
docker run --pull=never --rm --network none "$PG_IMAGE" \
    tar -C /usr/lib/x86_64-linux-gnu -chf - libpq.so.5 libicuuc.so.76 \
    libicui18n.so.76 libicudata.so.76 liburing.so.2 libxml2.so.2 \
    libLLVM.so.19.1 libz3.so.4 | tar -xf - -C "$pg/libs"
export PG_BIN_DIR="$pg/usr/lib/postgresql/18/bin" PG_LIB_DIR="$pg/libs"
```

Run from the repository root. Choose a fresh private output location. The launcher refuses to reuse an existing trial directory. Check each report for the ordered result counts and both PostgreSQL profiles before using its numbers.

```bash
set -euo pipefail
unset POSTGRES_URL RIFFDBD_BIN SKIP_BUILD_RIFFDBD CARGO_TARGET_DIR
out=$(mktemp -d)
export RIFFDB_BENCH_DB_ROOT=$(mktemp -d "$HOME/db912.XXXXXXXX")
for run in native-smoke docker-smoke native-01 docker-01 docker-02 native-02 \
           docker-03 native-03 native-04 docker-04
do
    scale=full
    if [[ $run == *-smoke ]]; then scale=smoke; fi
    ./benchmarks/run-saas-postgres-comparison "${run%%-*}" "$scale" "$out/$run"
    cmp "$out/native-smoke/settings" "$out/$run/settings"
    cmp "$out/native-smoke/server.sha256" "$out/$run/server.sha256"
done
```

## Post-rebase verification on native PostgreSQL 18.7 (c59c3c2df)

After rebasing `WP-912` onto `main` at `d58f31744` (incorporating `WP-1040`–`WP-1042`, including `StreamQuery` multi-page cursor streaming, and the `d58f31744` journal tail-sentinel and span-allocation improvements), clean revision `c59c3c2dff0c13f4e300a3e06a0b7a8817792638` was verified on the same C3D host (`8 vCPU, AMD EPYC 9B14`, 32 GiB RAM, Ubuntu 26.04.1 LTS) against native host PostgreSQL 18.7 (`postgres_connect_path: native_loopback`, 256 MiB shared buffers, 128 max connections, fsync/full-page writes/synchronous commit on).

One `--self-test`, one `--smoke` run, and three consecutive `--full` runs completed with fresh databases and unchanged SHA-256 digests for `riffdbd`, `riffdb-saas-query-bench`, `Cargo.lock`, and `benchmarks/saas-query-bench/Cargo.lock`. All three full runs passed 20 analytics parity checks, six write/saga parity checks, and all seven ordered advanced-query parity checks (`128 / 10 / 6 / 10 / 10 / 16 / 8` verified ordered rows).

Compared with the pre-rebase native PostgreSQL 18.6 measurements above:

- **Four-page cursor scan (`multi_page_cursor_scan`)**: public gRPC median p50 dropped from **1,183.5 µs** (`867 QPS`) to **463 µs** (**2,121 QPS** — **2.56× lower p50**, **2.45× higher QPS**).
- **Seven-read concurrent mix**: public gRPC led native PostgreSQL `safe-app` at every concurrency level (`c=1`: **2,478** vs `2,352 QPS`; `c=8`: **10,785** vs `9,753 QPS`, `+10.6%` with 35% lower p99; `c=32`: **13,851** vs `11,637 QPS`, `+19.0%` with 38% lower p99) and also led native PostgreSQL `minimal` at `c=32` in all three runs (**13,851** vs `13,616 QPS`, `+1.7%`, with **5,252 µs** vs `8,821 µs` p99 — **40% lower p99**).

### Single reads (3-run medians, microseconds and QPS)

| Workload | Path | p50 | p95 | p99 | Mean | Median QPS | QPS by run |
|---|---|---:|---:|---:|---:|---:|---|
| Four cursor pages | Public gRPC | 463 | 526 | 542 | 470 | 2121 | 2157 / 1991 / 2121 |
| Four cursor pages | PG minimal | 237 | 269 | 281 | 242 | 4117 | 3950 / 4165 / 4117 |
| Four cursor pages | PG safe-app | 302 | 332 | 359 | 304 | 3278 | 3375 / 2539 / 3278 |
| Four cursor pages | In process | 42 | 50 | 55 | 43 | 22933 | 22933 / 22964 / 22696 |
| Fuzzy text | Public gRPC | 346 | 387 | 412 | 341 | 2921 | 2957 / 2819 / 2921 |
| Fuzzy text | PG minimal | 418 | 446 | 457 | 419 | 2379 | 2379 / 2366 / 2380 |
| Fuzzy text | PG safe-app | 494 | 530 | 552 | 496 | 2011 | 2011 / 2003 / 2017 |
| Fuzzy text | In process | 49 | 56 | 64 | 50 | 19690 | 20056 / 19690 / 19087 |
| Regex | Public gRPC | 382 | 429 | 474 | 383 | 2600 | 2683 / 2600 / 2535 |
| Regex | PG minimal | 186 | 203 | 209 | 188 | 5301 | 5301 / 5314 / 5163 |
| Regex | PG safe-app | 252 | 278 | 296 | 254 | 3914 | 3914 / 3667 / 3915 |
| Regex | In process | 38 | 45 | 51 | 39 | 25065 | 24627 / 25065 / 25281 |
| Nearest join | Public gRPC | 530 | 584 | 597 | 534 | 1868 | 1842 / 1868 / 1948 |
| Nearest join | PG minimal | 108 | 125 | 136 | 112 | 8875 | 8694 / 9066 / 8875 |
| Nearest join | PG safe-app | 242 | 277 | 297 | 231 | 4310 | 4310 / 3977 / 5746 |
| Nearest join | In process | 50 | 59 | 64 | 51 | 19290 | 19426 / 19082 / 19290 |
| Hybrid RRF | Public gRPC | 357 | 405 | 423 | 360 | 2767 | 2767 / 2517 / 3022 |
| Hybrid RRF | PG minimal | 483 | 501 | 516 | 483 | 2066 | 2066 / 2074 / 2059 |
| Hybrid RRF | PG safe-app | 558 | 584 | 614 | 560 | 1783 | 1783 / 1783 / 1786 |
| Hybrid RRF | In process | 48 | 56 | 60 | 49 | 19992 | 19992 / 20052 / 19453 |
| Wide page | Public gRPC | 310 | 360 | 409 | 315 | 3161 | 2736 / 3161 / 3179 |
| Wide page | PG minimal | 136 | 152 | 160 | 136 | 7315 | 5876 / 7315 / 7329 |
| Wide page | PG safe-app | 253 | 273 | 289 | 254 | 3917 | 3913 / 3917 / 4902 |
| Wide page | In process | 12 | 15 | 21 | 12 | 77760 | 77942 / 77760 / 74990 |
| Joined ordering | Public gRPC | 266 | 298 | 318 | 267 | 3724 | 3799 / 3628 / 3724 |
| Joined ordering | PG minimal | 157 | 175 | 202 | 159 | 6242 | 4604 / 6242 / 6275 |
| Joined ordering | PG safe-app | 300 | 341 | 351 | 305 | 3263 | 3232 / 3263 / 4401 |
| Joined ordering | In process | 57 | 66 | 70 | 58 | 16993 | 16993 / 17038 / 16638 |

### Seven-read mix by worker count (3-run medians, microseconds and QPS)

| Workers | Path | p50 | p95 | p99 | Mean | Median QPS | QPS by run |
|---:|---|---:|---:|---:|---:|---:|---|
| 1 | Public gRPC | 357 | 561 | 803 | 402 | 2478 | 2536 / 2470 / 2478 |
| 1 | PG minimal | 272 | 971 | 1246 | 352 | 2831 | 2846 / 2831 / 2817 |
| 1 | PG safe-app | 326 | 1065 | 1351 | 424 | 2352 | 2352 / 2345 / 2363 |
| 1 | In process | 54 | 76 | 142 | 55 | 17689 | 17771 / 17196 / 17689 |
| 8 | Public gRPC | 689 | 1201 | 1528 | 727 | 10785 | 10407 / 10811 / 10785 |
| 8 | PG minimal | 391 | 1441 | 1819 | 540 | 14535 | 14535 / 11605 / 14539 |
| 8 | PG safe-app | 670 | 1637 | 2353 | 765 | 9753 | 12567 / 9630 / 9753 |
| 8 | In process | 87 | 125 | 141 | 85 | 91543 | 91806 / 90395 / 91543 |
| 32 | Public gRPC | 2120 | 3794 | 5252 | 2216 | 13851 | 14057 / 13851 / 13851 |
| 32 | PG minimal | 1645 | 5584 | 8821 | 2110 | 13616 | 13579 / 13789 / 13616 |
| 32 | PG safe-app | 2053 | 5867 | 8533 | 2456 | 11637 | 11637 / 11671 / 11613 |
| 32 | In process | 87 | 124 | 215 | 102 | 206771 | 214765 / 206771 / 139737 |

In-process nearest-join routing across the three runs: `c=1` `14 / 14 / 14` HNSW (`0 / 0 / 0` exact), `c=8` `107 / 100 / 111` HNSW (`7 / 14 / 3` exact), `c=32` `443 / 447 / 438` HNSW (`15 / 11 / 20` exact).

```bash
set -euo pipefail
unset POSTGRES_URL RIFFDBD_BIN SKIP_BUILD_RIFFDBD CARGO_TARGET_DIR
export PATH="$(pg_config --bindir):$PATH"
./benchmarks/run-saas-query-bench --self-test
./benchmarks/run-saas-query-bench --smoke --json-out smoke.json
for run in 1 2 3; do
    ./benchmarks/run-saas-query-bench --full --json-out "full-$run.json"
done
```
