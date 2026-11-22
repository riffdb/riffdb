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
requirements: [END-005, END-006, END-007, END-008, END-012, END-013, END-014, END-015, END-016, END-017, REP-004, REP-005, REP-006, REP-011]
packages: [WP-971, WP-972, WP-973, WP-974, WP-975]
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations:
  - id: validator-rejects-every-failure-class
    description: The receipt validator self-test rejects every class decisions 9, 17, and 18 name, including a missing catalog ID, an unwitnessed scenario, an oracle violation inside a host-invalid window, and an unregistered attempt.
    package: WP-971
    proof: multi_node_endurance_validator_rejects_every_failure_class
  - id: oracle-detects-injected-defects
    description: The history oracle detects every injected defect class of decisions 12 and 13 from a recorded history, including a misclassified error and a non-conserved consumer effect.
    package: WP-972
    proof: history_oracle_detects_every_injected_defect_class
  - id: oracle-accepts-clean-real-history
    description: A clean history recorded from real daemons passes the oracle in its continuous and complete modes.
    package: WP-972
    proof: history_oracle_accepts_a_clean_two_node_history
  - id: conversion-preserves-authoritative-state
    description: The pre-phase converts a historied 0.2.5 store by the supported procedure and the before-and-after comparison of decision 14 passes; a dropped outbox row or consumer checkpoint fails it.
    package: WP-974
    proof: upgrade_pre_phase_conversion_preserves_authoritative_state
  - id: shake-down-subset-in-battery
    description: A seeded ten-minute shake-down subset runs every scenario family on local containers in the full battery.
    package: WP-974
    proof: multi_node_shake_down_subset_passes_on_local_containers
  - id: release-tag-requires-receipt
    description: The release-tag check refuses 0.3.0 without a qualifying receipt bound to the exact release artifact.
    package: WP-975
    proof: release_tag_requires_a_qualifying_multi_node_endurance_receipt
review_triggers:
  - A scenario, witness, invariant, node, or profile is removed, or a threshold is changed after the freeze.
  - A partial, shake-down, failed, invalid, interrupted, or over-budget receipt is treated as qualifying.
  - Committed evidence contains a hostname, address, resource name, account, home path, credential, or raw log.
  - A fault control or history hook is added to a product protocol or a release binary.
  - A synthetic observation, a stopped-store edit, or an override flag satisfies a scenario.
---
# ADR-0385: Twenty Four Hour Multi Node Endurance Campaign

## Context

No long campaign has exercised replication: the 72-hour alpha run (END-009)
drove one daemon at four operations per second, the 24-hour TicketDesk
rehearsal (ADR-0265) drove one primary and does not qualify, and the only
replication evidence is the short WP-750 drill. No long run included a
follower, a failover, an online contract migration, an upgrade, a saga, or
hosted MCP traffic, and the real-daemon defects found in the week of
2026-11-16 were all in those combinations. On 2026-11-21 the maintainer decided
on a 24-hour multi-node campaign gating release 0.3.0. That authorizes this
draft, not its acceptance.

This record owns the claims, oracle, classification, and evidence; proposed
ADR-0386 owns machines, budget, fault mechanisms, and operations. The behaviour
under test is being built under proposed ADR-0377 to ADR-0384, so each
scenario names what must land first. `docs/performance/multi-node-endurance.md`
holds the catalog, oracle detail, and budget.

## Decision

1. **Gate.** Release 0.3.0 is not tagged unless the release-tag check verifies
   one uninterrupted `qualifying` receipt bound to the exact release artifact.
2. **Phases.** An attempt is an upgrade pre-phase, then profile A for 24
   measured hours on the converted store, then profile B for 3 measured hours,
   on the ADR-0386 machines and inside its budget.
3. **Profile A.** A primary and three voters, `commit_acknowledgement =
   "quorum"` with two required followers, `auto_failover = true`, default lease
   and election timeouts, commit profile `standard`, and a non-voter rotating
   slot (bootstrap target, restore target, read follower). With two voters
   no follower fault could overlap a primary fault.
4. **Profile B.** A primary and one follower, local acknowledgement, commit
   profile `hardened`, for direct-fence and accepted-loss promotion and
   retirement without a lease tracker; quorum under `hardened` is shake-down
   only.
5. **Databases and TLS.** Profile A serves the converted TicketDesk store, a
   saga application, and a database holding a projection above whatever
   per-source bound replaces the 65,536-row one (ADR-0384 decision 19(a)).
   Every listener and link uses auto-issued `direct_tls` leaves at the one-day
   minimum. One natural renewal per node and about eight retention cycles are
   sufficient (maintainer, 2026-11-21); nothing is time-compressed.
6. **Rates.** Correctness under combined faults, not throughput: profile A
   offers 100 commands/s and 400 reads/s, half the reads on followers, a
   ten-minute 300 commands/s burst each hour, and at most 32 in flight;
   profile B a quarter of each. The steady rate MUST be at most 25 percent and
   the burst at most 75 percent of the closed-loop capacity measured on the
   candidate binary in the attempt itself, before profile A starts.
7. **Workload.** Profile A clients use the candidate's generated bindings and
   public named operations only: Rust at the sustained rate; Go, TypeScript,
   and Python at fixed shares through the driver host with standby and
   replica endpoints; idempotent appends of unique elements to per-key logs;
   DSL sagas with compensations and a conservation law; events, the outbox,
   and two consumers; a 50,000-group projection; a columnar view, vector
   writes, and ANN queries on followers (WP-973); hosted MCP sessions; and
   follower reads at every consistency policy.
8. **Upgrade pre-phase.**
   - Install the published 0.2.5 artifact, pinned by SHA-256 in the frozen
     manifest and checked against its published checksums, never built from
     the tag. Drive it with a Rust client and TicketDesk contract built from
     the v0.2.5 tag under local acknowledgement until it holds at least one
     retention prune, one journal recycle, one 0.2.5 promotion, and one
     retired follower.
   - Upgrade by the procedure of the accepted record governing 0.2.5 to 0.3.0
     (today proposed ADR-0384 decision 18): retire followers, stop every node,
     dry run, convert, start the primary, take a base backup, empty and
     bootstrap every follower. `--accept-missing-promotion-receipt` is
     forbidden; its use fails the attempt. No release-pairs edge other than
     this procedure is exercised, and WP-978 removes the online edge first.
   - The outage runs from the first refused 0.2.5 write to the first
     quorum-acknowledged candidate write, against a frozen bound. The campaign
     contracts then deploy, the TicketDesk one as an online migration.
   - U2 requires only that the candidate refuses a 0.2.5 peer typed, with no
     corruption and no service (WP-970).
9. **Catalog, witnesses, prerequisites.** The scenarios are a frozen catalog
   fixture with an ID, family, slot, prerequisite packages, and a witness
   each: a recorded observation proving the fault reached its path. An ID
   absent from the run, run without its witness, or skipped because a
   prerequisite package is not closed in `work_packages.yaml` at the receipt's
   source revision makes the receipt `partial`. Edges no public observation
   can place (ADR-0380's prepare edges) are recorded as edge-hit counts and
   claim recovery only.
10. **Release binary only.** The qualifying run uses the release artifact;
    failpoints exist only in `test-fixtures` builds. Fault controls belong to
    the orchestrator (ADR-0386).
11. **Schedule.** Four six-hour laps rotate variants so each scenario runs at
    least twice, except those the catalog marks once-only; saga, client, and
    MCP scenarios have explicit slots inside other families; a seeded random
    kill lands about every 30 minutes; the last 90 minutes are fault-free.
12. **History oracle.** Each operation records invoke and return on one
    monotonic clock, worker, language, node, database, key, idempotency key,
    input digest, result class, and the commit sequence, incarnation,
    contract version, and token returned. Leadership epoch is not in public
    responses and is not recorded. A typed error is `failed` or `unknown` by
    a table derived from SPEC's commit-state semantics. A per-key read returns
    a bounded tail window and length at one snapshot sequence; full logs are
    compared from exports at checkpoints. The checker requires: every `ok`
    write present on every node and in every later default primary read and
    every read whose token covers it; no `failed` write ever read; an
    `unknown` write stable once read; every read a prefix of one per-key
    order; default primary reads linearizable; causal reads containing every
    write up to their token; `Bounded` and `Available` reads prefixes only;
    one effect and one stored outcome per idempotency key on every node and
    incarnation, and a different input refused.
13. **Cluster invariants.**
    - One primary: no write is acknowledged under an incarnation after a write
      under a higher one has returned, and a per-second probe write to every
      node is accepted by at most one per round, which covers switchovers.
    - Contract versions never regress on any node, and a successor is never
      observed before the migration status shows the required members
      prepared.
    - Each lap ends in a quiescent checkpoint that pauses every writer and
      drains consumers; every live node reaches one common applied sequence
      within a frozen bound or the attempt fails. There, replica content
      digests are equal and every projection equals an independent
      recomputation from that node's export.
    - Every committed event intent reaches each consumer and its effect is
      applied once; no intent of an uncommitted command is delivered; outbox
      rows equal committed intents at checkpoints.
    - Every saga ends terminal or abandoned with its uncompensated steps
      recorded, and the conservation law holds.
    - No follower inside its hold budget is answered `history_pruned`, and no
      projection is invalidated by a prune.
    - ANN results stay inside the caller's organization and policy and meet
      the declared recall against exact recomputation; with no public cache
      gauge, the ANN cache limit is a term of each node's memory model.
14. **Conversion oracle.** Around the pre-phase conversion, the authoritative
    export digest, consumer checkpoints, outbox rows, outcomes and idempotency
    records, and audit rows are equal before and after.
15. **Recovery bounds.** RPO is zero for every quorum-acknowledged write. In
    profile B, lag is induced before the fence; the excused range is derived
    by the oracle from the follower frontier observed before the fence, MUST
    be non-zero, and MUST equal the promotion receipt's. RTO is gated at
    ceilings for this machine shape, not service levels: 60 s automatic
    failover, including promotion validation on the long-running store; 30 s
    switchover pause; 120 s restart; 480 s restore into an empty replacement.
16. **Measurement.** Five-minute windows report p50, p95, p99, p99.9, and the
    exact maximum from a histogram spanning 1 microsecond to 120 s; a sample
    outside it fails the window. Fault-free windows must sustain the offered
    rates with p99 under 1 s, a liveness guard only. An operation has at most
    three retries, each inside an observed fault window (injection to
    recovered witness) plus 60 s. Resource growth stays inside the declared
    model. Every error is typed and in the closed table.
17. **Classification.** The validator alone derives `qualifying`,
    `shake_down`, `partial`, `failed`, `invalid_host`, `interrupted`, or
    `over_budget`. Any oracle violation is `failed` whatever the host validity
    and is repeated only after a product change or a maintainer decision. Every
    attempt is registered in the evidence ledger before its machines exist and
    is counted. `invalid_host`, `interrupted`, and `over_budget` share one
    limit: at most two repeats per release candidate without a product change;
    a third needs maintainer approval. The receipt records the attempt number.
18. **Receipt and evidence.** A versioned receipt binds the clean source
    revision, lock digest, release and 0.2.5 artifact and binary digests, the
    manifest, schedule, and catalog digests, per-machine host validity and
    provider records (ADR-0386), observation, action-result, history, and
    conversion digests, the checker identity, and the hardened shake-down
    receipt. It lives under `release/evidence/multi-node-endurance/` with
    bounded summaries only. A failed run keeps its receipt with the first
    violated invariant and a bounded history excerpt.
19. **Shake-down and freeze.** A 45-minute local profile runs every scenario
    once under both commit profiles; its receipt is always `shake_down`, and a
    seeded ten-minute subset runs in the full battery. Workload, catalog,
    schedule, thresholds, error table, resource model, and hardware inventory
    are frozen by digest before the qualifying run; an unmet threshold blocks
    the release and is not lowered.
20. **Requirements.** This revision registers END-012 to END-018 in SPEC
    (binding on acceptance): END-012 WP-975, END-013 WP-971, END-014 WP-974,
    END-015 and END-016 WP-972, END-017 WP-972 and WP-975, END-018 WP-971.

## Options considered

1. **Upgrade inside the 24-hour run:** rejected; it converts an almost empty
   store and needs 0.2.5-deployable campaign contracts and recorders.
2. **Extend the alpha harness, or use the simulator:** rejected; both assume
   one daemon or no network.
3. **Leadership epoch in command responses:** rejected; a product change for
   a check that incarnation plus the probe writer already covers.

## Consequences

- Replication, failover, migration, conversion, sagas, and MCP are qualified
  together for the first time, by a client-side history.
- Given up for cost: latency and RTO as service-level claims, and long
  profile B coverage.
- Buildable now: WP-971, WP-972, most of WP-973, and the scenarios the catalog
  marks "now"; WP-975 waits on WP-950 to WP-960, WP-965 to WP-970, WP-976 to
  WP-979, and the ADR-0384 decision 19(a) projection packages.
- Out of scope: throughput qualification and product behaviour changes.

## Standing design tests

- **Interface safety:** the campaign adds no product surface; fault controls,
  recording, and probes live outside the release binary.
- **Scale:** the history check is linear in recorded operations; receipts,
  action results, waits, queues, and diagnostics are bounded.

## Checks

- Validator self-test, oracle injected-defect tests, and a shake-down subset
  in the full battery; release-tag verification of the exact artifact.
