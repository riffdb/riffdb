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

No long campaign has exercised replication. The 72-hour alpha run (END-009) drove
one daemon, no follower, at four operations per second against release 0.1.0.
The 24-hour TicketDesk rehearsal (ADR-0265) drove one primary and records
itself as not qualifying. The only replication evidence is the short WP-750
drill. No long run included a follower, a failover, an online contract
migration, a format upgrade, a saga, or hosted MCP traffic, and the defects
found by real-daemon tests in the week of 2026-11-16 were all in those
combinations. The maintainer decided in session on 2026-11-21 to plan another
24-hour campaign, multi-node, as a gate for release 0.3.0. That authorizes
this draft, not its acceptance.

The behaviour the campaign must prove is still being built under proposed
ADR-0377 to ADR-0384, which this record cannot require. It therefore fixes the
campaign's shape, oracle, and evidence rules, and names per scenario what must
land first. The full scenario matrix and oracle are in
`docs/performance/multi-node-endurance.md`; this record decides and that page
details. Existing END requirements and the alpha 72-hour gate are unchanged.

## Decision

1. **Gate.** Release 0.3.0 is not tagged without one uninterrupted, valid,
   24-hour multi-node endurance receipt, classified `qualifying`, bound to the
   exact release artifact. WP-971 to WP-975 are registered as
   `multi-node-endurance`. The alpha 72-hour gate, the ADR-0265 rehearsal, and
   every performance gate keep their own authority; this campaign claims no
   `PERF-*` requirement.
2. **Profile A (main).** Five machines: a primary, three voter followers, and
   one rotating slot used for fresh bootstrap, restore, and a non-voter read
   follower. `commit_acknowledgement = "quorum"` with two required followers,
   `auto_failover = true`, lease and election timeouts at product defaults,
   commit profile `standard`. Three voters, because with two an election needs
   both and no follower fault could overlap a primary fault.
3. **Profile B (secondary).** Two machines, concurrent for the same 24 hours:
   primary and one follower, local acknowledgement, no voters, commit profile
   `hardened`. It exists for direct-fence promotion, accepted-loss promotion
   with a recorded non-zero RPO, and retirement without a lease tracker, none
   of which profile A can reach. Profile A's shake-down schedule also runs once
   under `hardened` on the release candidate and is bound into the receipt.
4. **Databases and TLS.** Profile A replicates three named databases:
   TicketDesk, a saga application, and one holding a projection above the
   65,536-group source bound. Every listener and link uses `direct_tls` with
   auto-issued leaves at the one-day minimum, so each node renews once near
   hour 16 with no compressed clock. No setting is shortened below a value the
   product accepts in production.
5. **Machines.** Each database machine is 8 vCPU, 32 GiB, at least 500 GiB
   durable SSD, same zone, private network; one 16-vCPU load machine hosts
   clients, relays, recorder, and controller and supplies the single
   monotonic clock for recorded operations. The ADR-0146 whole-window host
   validity rule applies per machine. Evidence describes machines by
   specification only.
6. **Rates.** Profile A offers 200 commands/s and 800 reads/s, half the reads
   on followers, with a ten-minute 600 commands/s burst each hour and at most
   64 in flight; profile B offers 50 and 200 with a 150 burst and 16 in
   flight. The manifest may be frozen only if the steady rate is at most 25
   percent and the burst at most 75 percent of the quorum-acknowledged
   capacity the shake-down measures on the campaign machines.
7. **Workload.** Rust drives the sustained rate; Go, TypeScript, and Python
   each hold a fixed share through the driver host with standby and replica
   endpoints, and each records a full history. The workload includes
   idempotent appends of unique elements to per-key logs, DSL sagas with
   compensations in a new example application (no example has one today),
   events, the durable outbox and two consumers, a grouped projection of about
   50,000 groups, a columnar view on followers, hosted MCP sessions, and
   causal, bounded, and available follower reads. Clients use public named
   operations and least-authority roles only.
8. **Schedule.** Four six-hour laps. Each lap runs every scenario family
   (retention, contract migration, promotion and retirement, backup and
   restore, network, disk and clock, certificates) with the variant rotated,
   so each of the 56 scenarios runs at least twice, except the upgrade and
   per-node certificate renewal, which run once. Combinations are forced
   three ways: scenarios are sequences (prune, then promote; propose, then
   kill), the saga, client, and MCP track never pauses, and a seeded random
   kill lands about every 30 minutes. The last 90 minutes are fault-free.
9. **Prerequisites.** Each scenario names the packages that must be complete
   before it can pass. A run that skips any scenario is `partial`, lists each
   skip with the package it waits for, and cannot qualify. Scenarios needing
   nothing unbuilt are implemented first, so the campaign grows with the
   feature work and runs in full only on the release candidate.
10. **Release binary only.** The qualifying run uses the release artifact.
    Failpoints exist only in `test-fixtures` builds, so kills are placed by
    observing public status and files; exact crash tables stay in the
    process-cut tests. Fault controls belong to the orchestrator: per-link
    relays, an I/O throttle, a clock step, and signals.
11. **Upgrade.** The cluster starts lap 1 on the published previous release,
    pinned by digest, and is upgraded under load by the documented procedure,
    including the offline conversion step; a mixed pair must refuse typed.
    The write outage is measured against a frozen bound.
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
    acknowledged write: 30 s automatic failover, 15 s switchover write pause,
    60 s restart, 240 s restore into an empty replacement.
15. **Measurement.** Five-minute windows report p50, p95, p99, p99.9, and the
    exact maximum from a histogram spanning 1 microsecond to 120 s; a sample
    outside it fails the window, and there is no overflow bucket. Fault
    windows are reported, not dropped. Fault-free windows sustain the offered
    rates with p95 under 100 ms and p99 under 250 ms. A logical operation has
    at most three retries, each inside a scheduled fault window plus 60 s;
    attempts reconcile exactly. Resource growth stays inside the declared
    fixed-plus-retained model on every node. Every error is typed and
    expected by a closed table; any other error fails the run.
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
    hostname, address, DNS name, account or project name, home path,
    credential or credential digest, private key, process arguments, raw log,
    or tool output. A validator self-test in the full battery rejects each
    failure class the oracle and receipt rules name.
18. **Shake-down.** A 45-minute profile runs every scenario once on one
    machine with local processes and relayed links. Its receipt is always
    `shake_down`. A seeded ten-minute subset runs in the full battery.
19. **Freeze.** Workload, schedule, thresholds, error table, resource model,
    and hardware inventory are frozen by digest before the qualifying run.
    An unmet threshold blocks the release; it is not lowered.
20. **SPEC wording.** WP-971 adds seven requirements at the next free END
    identifiers, with the wording proposed in the design page: the release
    gate, topology, scenario combination, client history, cluster invariants,
    recovery and measurement, and evidence redaction.

## Options considered

1. **Extend the alpha harness to several nodes:** rejected as the vehicle; its
   validator, fault script, and fixed 20-minute cadence assume one daemon. Its
   conventions are kept.
2. **Primary and two voters:** rejected for the main profile (decision 2); the
   pair survives as profile B's distinct code paths.
3. **Simulator only:** rejected; it models storage, not network or replication.
4. **Failpoint build for the qualifying run:** rejected; evidence binds what ships.

## Consequences

- Replication, failover, migration, upgrade, sagas, and MCP are qualified
  together for the first time, by a client-side history rather than by
  server-reported health.
- Cost: eight machines for a day per attempt, plus shake-downs; about 20,000
  to 28,000 lines of harness, oracle, workload, and scenarios.
- Buildable now: WP-971, WP-972, most of WP-973, and 25 of 56 scenarios.
  Waiting: 31 scenarios on WP-950 to WP-960 and on the projection work
  (ADR-0383, to be rewritten on ADR-0384), and WP-975 on all of them.
- A campaign defect and a product defect look alike in a red receipt; the
  injected-defect tests of WP-972 are what make the oracle trustworthy.
- **Open questions.** (a) Where it runs and at what cost per attempt. (b)
  Whether one natural certificate renewal and roughly eight retention cycles
  in 24 hours are enough, or a longer run is wanted. (c) Whether the published
  0.2.5 artifact is the upgrade source, or a build from its tag. (d) Whether a
  run invalidated by host interference may be repeated without a product
  change, and how many times. (e) Whether quorum under `hardened` needs its
  own 24 hours. (f) Whether the 30 s failover bound should include promotion
  validation on a large store. (g) Whether a vector index is in scope. (h)
  Whether the initial latency bounds, taken from ADR-0265's single node, are
  right under quorum acknowledgement.
- Out of scope: throughput qualification and any change to product behaviour.

## Standing design tests

- **Interface safety:** the campaign adds no product surface. Fault controls,
  history recording, and probes live in the orchestrator and clients; no
  application or operator interface gains a bypass, and the release binary
  carries no campaign hook.
- **Scale:** the history check is linear in recorded operations; receipts,
  action results, waits, queues, and diagnostics are bounded.

## Checks

- Validator and oracle self-tests with injected defects, and a seeded
  shake-down subset, in `./scripts/ci-all`.
- Release-receipt verification for the exact tagged artifact.
