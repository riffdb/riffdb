---
adr: "0385"
title: Twenty Four Hour Multi Node Endurance Campaign
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0146, ADR-0178, ADR-0265, ADR-0337, ADR-0352, ADR-0353, ADR-0366, ADR-0375]
amends: []
supersedes: []
requirements: [END-005, END-006, END-007, END-008, END-010, REP-004, REP-005, REP-006, REP-011]
packages: [WP-971, WP-972, WP-973, WP-974, WP-975]
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers:
  - A scenario, invariant, node, or profile is removed, or a threshold is changed after the freeze.
  - A partial, shake-down, failed, or interrupted receipt is treated as qualifying.
  - Committed evidence contains a hostname, address, account, home path, credential, or raw log.
  - A fault control or history hook is added to a product protocol or a release binary.
  - A synthetic observation or a stopped-store edit satisfies a scenario.
---
# ADR-0385: Twenty Four Hour Multi Node Endurance Campaign

## Context

No long campaign has exercised replication: the 72-hour alpha run (END-009)
drove one daemon at four operations per second on release 0.1.0, the 24-hour
TicketDesk rehearsal (ADR-0265) drove one primary and does not qualify, and
the only replication evidence is the short WP-750 drill. No long run included
a follower, a failover, an online contract migration, a format upgrade, a
saga, or hosted MCP traffic, and the real-daemon defects found in the week of
2026-11-16 were all in those combinations. On 2026-11-21 the maintainer
decided on a 24-hour multi-node campaign gating release 0.3.0 and chose the
topology of decision 5. That authorizes this draft, not its acceptance.

The behaviour the campaign must prove is still being built under proposed
ADR-0377 to ADR-0384, which this record cannot require. It therefore fixes the
campaign's shape, oracle, and evidence rules, and names per scenario what must
land first. `docs/performance/multi-node-endurance.md` holds the scenario
matrix, oracle, and machine plan. Existing END requirements are unchanged.

## Decision

1. **Gate.** Release 0.3.0 is not tagged without one uninterrupted, valid,
   24-hour multi-node endurance receipt, classified `qualifying`, bound to the
   exact release artifact; WP-971 to WP-975 build it. No existing gate
   changes and no `PERF-*` requirement is claimed.
2. **Profile A (main, 24 hours).** A primary, three voter followers, and a
   rotating slot (fresh bootstrap, restore target, non-voter read follower)
   on the load machine's second disk. `commit_acknowledgement = "quorum"`
   with two required followers, `auto_failover = true`, default lease and
   election timeouts, commit profile `standard`. Three voters: with two, an
   election needs both and no follower fault could overlap a primary fault.
3. **Profile B (secondary, 6 hours).** After profile A, on two of the same
   machines: primary and one follower, local acknowledgement, no voters,
   commit profile `hardened`, one lap, for direct-fence promotion, accepted
   loss with a recorded non-zero RPO, and retirement without a lease tracker,
   none reachable in profile A. Quorum under `hardened` is shake-down only.
4. **Databases and TLS.** Profile A replicates three named databases:
   TicketDesk, a saga application, and one holding a projection above the
   65,536-group source bound. Every listener and link uses `direct_tls` with
   auto-issued leaves at the one-day minimum, so each node renews once near
   hour 16 with no compressed clock. One natural renewal and about eight
   retention cycles are sufficient (maintainer, 2026-11-21).
5. **Machines and cost.** The only topology: four replica machines (4 vCPU, 16
   GiB, 250 GiB durable SSD) and one load machine (8 vCPU, 32 GiB, a second
   independent disk), same zone, private network, one replica per machine and
   disk. An attempt is 148 machine-hours (720 vCPU-hours): five machines for 26
   hours (profile A's 24 plus setup, host validity, and copy-out), then two
   replicas and the load machine for profile B's 6. Machines are created from a
   prepared image per attempt and deleted with their disks as soon as their
   profile ends; nothing runs between attempts. The validator rejects as
   non-qualifying an attempt over 148 machine-hours or with any created machine
   lacking a deletion record. Instances and disks get discreet generic names
   (`test1`, `test1-data`, and so on); no resource name contains `riffdb` or
   any product or project name. Preemptible capacity never serves a qualifying
   run. ADR-0146 host validity applies per machine; evidence names machines by
   specification only. The topology is data, so a workstation shake-down runs
   the same orchestration; the harness is built with no cloud time, and its
   first run on separate machines is the one-time calibration of about 5
   machine-hours before the freeze.
6. **Rates.** The purpose is correctness under combined faults, not
   throughput. Profile A offers 100 commands/s and 400 reads/s, half the
   reads on followers, with a ten-minute 300 commands/s burst each hour and
   at most 32 in flight; profile B offers a quarter of each. The manifest may
   be frozen only if the steady rate is at most 25 percent and the burst at
   most 75 percent of the capacity calibration measures on these machines.
7. **Workload.** Rust drives the sustained rate; Go, TypeScript, and Python
   each hold a fixed share through the driver host with standby and replica
   endpoints, and each records a full history. The workload includes
   idempotent appends of unique elements to per-key logs, DSL sagas with
   compensations in a new example application (no example has one today),
   events, the outbox and two consumers, a 50,000-group projection, a columnar
   view and vector index writes with ANN queries on followers (WP-973), hosted
   MCP sessions, and follower reads at every consistency policy, through
   public named operations only. The release binary has no ANN cache gauge and
   the campaign adds none: the cache limit is a term of each node's memory
   model, and ANN results are checked against exact recomputation for
   organization scope and the declared recall.
8. **Schedule.** Four six-hour laps. Each lap runs every scenario family
   (retention, contract migration, promotion and retirement, backup and
   restore, network, disk and clock, certificates) with the variant rotated,
   so each of the 56 scenarios runs at least twice, except the upgrade and
   per-node certificate renewal, which run once. Combinations are forced:
   scenarios are sequences (prune, then promote), the saga, client, and MCP
   track never pauses, and a seeded random kill lands about every 30
   minutes. The last 90 minutes are fault-free.
9. **Prerequisites.** Each scenario names the packages that must be complete
   before it can pass. A run that skips any scenario is `partial`, lists each
   skip with the package it waits for, and cannot qualify.
10. **Release binary only.** The qualifying run uses the release artifact.
    Failpoints exist only in `test-fixtures` builds, so kills are placed by
    observing public status and files; exact crash tables stay in the
    process-cut tests. Fault controls belong to the orchestrator: per-link
    relays, an I/O throttle, a clock step, and signals.
11. **Upgrade.** Lap 1 starts on the published 0.2.5 release artifact,
    installed by the signed installer and pinned by digest in the frozen
    manifest, never built from the tag. The cluster is upgraded under load by
    the documented 0.2.5 to 0.3.0 procedure, whatever it finally is, and the
    write outage is measured against a frozen bound.
12. **History oracle.** Every client operation is recorded with invoke and
    return times, key, idempotency key, input digest, result class (`ok`,
    `failed`, `unknown`), and the sequence, incarnation, epoch, contract
    version, and token returned. The checker requires: every `ok` write
    present on every node and in every later linearizable or token-carrying
    read; no `failed` write ever read; an `unknown` write stable once
    observed; all reads of a key prefixes of one order, linearizable on the
    primary and under causal tokens, sequentially consistent and monotonic
    per session otherwise; one effect and one stored outcome per idempotency
    key on every node and incarnation.
13. **Cluster invariants.** No write invoked after a higher epoch or
    incarnation first acknowledged is acknowledged under a lower one, and a
    per-second probe write is accepted by at most one node. Observed contract
    versions never go backwards on any node, and a successor is never
    observed before the migration status shows the required members prepared.
    At each lap's quiescent checkpoint, replica content digests are equal and
    every projection on every node equals an independent recomputation from
    exported authoritative state. Every saga ends in a declared terminal
    state or is abandoned with its uncompensated steps recorded, and the saga
    application's conservation law holds. No follower inside its hold budget
    is answered `history_pruned`, and no projection is invalidated by a prune.
14. **Recovery bounds.** RPO is zero for every quorum-acknowledged write; in
    profile B the only permitted loss is the exact range a promotion receipt
    records. RTO is measured for every event from injection to the first
    acknowledged write and gated at ceilings for this machine shape, not
    product service levels: 60 s automatic failover, including promotion
    validation on the long-running campaign store, 30 s switchover write
    pause, 120 s restart, 480 s restore into an empty replacement.
15. **Measurement.** Five-minute windows report p50, p95, p99, p99.9, and the
    exact maximum from a histogram spanning 1 microsecond to 120 s; a sample
    outside it fails the window, and there is no overflow bucket. Fault windows
    are reported, not dropped. Latency and throughput are recorded, not
    claimed: fault-free windows must sustain the offered rates with p99 under 1
    s, a liveness guard only. A logical operation has at most three retries,
    each inside a scheduled fault window plus 60 s; attempts reconcile exactly.
    Resource growth stays inside the declared fixed-plus-retained model on
    every node. Every error is typed and expected by a closed table; any other
    error fails the run.
16. **Receipt.** A versioned receipt binds the clean source revision, lock
    digest, release-artifact and binary digests, previous-release digest,
    manifest and schedule digests, per-machine host validity, observation,
    action-result, and history digests, checker identity, and the hardened
    shake-down receipt. `classification` is `qualifying`, `shake_down`,
    `partial`, `failed`, or `interrupted`; only the validator derives it. A
    failed or interrupted run keeps its receipt with the first violated
    invariant and a bounded history excerpt, and is never relabelled.
17. **Evidence.** Receipts live under `release/evidence/multi-node-endurance/`.
    Raw histories and logs stay outside the repository; only digests and
    bounded summaries are committed. Committed evidence never contains a
    hostname, address, DNS name, account or project name, home path, credential
    or credential digest, private key, process arguments, raw log, or tool
    output. A validator self-test in the full battery rejects each failure
    class the oracle and receipt rules name.
18. **Shake-down.** A 45-minute profile runs every scenario once on one
    workstation, in containers with injected network faults, under both
    commit profiles. Its receipt is always `shake_down` and claims no timing.
    A seeded ten-minute subset runs in the full battery.
19. **Freeze.** Workload, schedule, thresholds, error table, resource model,
    and hardware inventory are frozen by digest before the qualifying run. An
    unmet threshold blocks the release; it is not lowered. A run invalidated by
    host interference, not by a product failure, may be repeated without a
    product change at most twice per release candidate; a third repeat needs
    explicit maintainer approval. The receipt records the attempt count.
20. **SPEC wording.** WP-971 adds END-012 to END-018 to `SPEC.md` with the
    wording proposed in the design page.

## Options considered

1. **Extend the alpha harness, use the simulator, or a failpoint build:**
   rejected; the alpha tools assume one daemon (their conventions are kept),
   the simulator has no network, and evidence binds what ships.
2. **Eight 8-vCPU machines for both profiles** (208 machine-hours): rejected.
3. **Profile B as extra processes beside profile A** (130): rejected; shared
   CPU and machine-wide faults would blur both verdicts.
4. **Three 2-vCPU replicas with two voters** (122): rejected; the overlap
   scenarios become unavailability and CPU starvation causes false elections.

## Consequences

- Replication, failover, migration, upgrade, sagas, and MCP are qualified
  together for the first time, by a client-side history.
- Cost: 148 machine-hours (720 vCPU-hours) per attempt and nothing between
  attempts; about 20,000 to 28,000 lines of harness.
- Given up for cost: latency and RTO as service-level claims, 24 hours of
  profile B, and an isolated machine for the rotating slot.
- Buildable now: WP-971, WP-972, most of WP-973, and 25 of 56 scenarios.
  Waiting: 31 scenarios on WP-950 to WP-970, and WP-975 on all of them.
- Out of scope: throughput qualification and any change to product behaviour.

## Standing design tests

- **Interface safety:** the campaign adds no product surface. Fault controls,
  recording, and probes live in the orchestrator and clients; no interface
  gains a bypass and the release binary carries no campaign hook.
- **Scale:** the history check is linear in recorded operations; receipts,
  action results, waits, queues, and diagnostics are bounded.

## Checks

- Oracle self-tests with injected defects and a shake-down subset in CI.
- Release-receipt verification for the exact tagged artifact.
