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
requirements: [END-005, END-006, END-007, END-008, REP-004, REP-005, REP-006, REP-011]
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
    description: The pre-phase converts a historied 0.2.5 store by the supported procedure and the public-surface comparison of decision 14 passes with only the declared deltas; a dropped entity, a moved consumer checkpoint, or a changed stored outcome fails it.
    package: WP-975
    proof: upgrade_pre_phase_conversion_preserves_authoritative_state
  - id: shake-down-subset-in-battery
    description: A seeded ten-minute shake-down subset runs every scenario family on local containers in the full battery, starting from a fresh candidate store until the pre-phase prerequisites close.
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

No long campaign has run a follower, failover, online migration, upgrade,
saga, or hosted MCP traffic (END-009, ADR-0265, WP-750), and the real-daemon
defects found in the week of 2026-11-16 were all in those combinations. On
2026-11-21 the maintainer decided on a 24-hour multi-node campaign gating
release 0.3.0. That authorizes this draft, not its acceptance.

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
   slot (bootstrap target, restore target, read follower).
4. **Profile B.** A primary and one follower, local acknowledgement, commit
   profile `hardened`, for direct-fence and accepted-loss promotion and
   retirement without a lease tracker; quorum under `hardened` is shake-down
   only.
5. **Databases and TLS.** Profile A serves the converted TicketDesk store, a
   saga application, and a projection above the per-source bound of ADR-0384
   decision 19(a). Links use auto-issued one-day `direct_tls` leaves; one
   natural renewal per node and about eight retention cycles are sufficient
   (maintainer, 2026-11-21); nothing is time-compressed.
6. **Rates.** Correctness under combined faults, not throughput: profile A
   offers 100 commands/s and 400 reads/s, half the reads on followers, a
   ten-minute 300 commands/s burst each hour, and at most 32 in flight;
   profile B a quarter of each. Each profile's steady rate MUST be at most 25
   percent and its burst 75 percent of the closed-loop capacity a probe
   measures on the candidate, in its commit profile, inside the attempt.
7. **Workload.** Profile A clients use the candidate's bindings and public
   named operations only, in four languages (Go, TypeScript, and Python
   through the driver host), with per-key unique appends, DSL sagas with a
   conservation law, events, the outbox and two consumers, a 50,000-group
   projection, a columnar view, vectors and ANN queries (WP-973), hosted MCP,
   and follower reads at every consistency policy.
8. **Upgrade pre-phase.**
   - The published 0.2.5 artifact (pinned SHA-256 and its published checksums,
     never built from the tag) runs under local acknowledgement, driven by a
     Rust client and TicketDesk contract built from the v0.2.5 tag, in the
     manifest's fixed order: a promotion, re-bootstrap of the fenced node, a
     retirement, then the online prune and journal recycle last, with no
     follower restart after the prune (ADR-0383's probe found restart,
     promotion, and bootstrap fail after a replicated prune).
   - Then the procedure of the accepted record governing 0.2.5 to 0.3.0 (today
     proposed ADR-0384 decision 18): retire followers; take a verified backup
     of the primary with the 0.2.5 binary; pause writers and take the before
     export, its frontier bound to the cut receipt; stop every node; dry run;
     convert; start the primary; take a base backup; empty and bootstrap every
     follower. `--accept-missing-promotion-receipt` is forbidden. An operator
     acceptance the projection-successor record requires on the converted
     store is a declared manifest step, never an override.
   - U1, U3, and all of profile A require the projection successor (ADR-0384
     decision 19(a)), because followers bootstrap from a pruned store. WP-978
     removes the online edge first. U2 requires only the candidate's typed
     refusal of a 0.2.5 peer (WP-970).
9. **Catalog, witnesses, prerequisites.** The scenarios are a frozen catalog
   fixture with an ID, family, slot, prerequisite packages, and a witness
   each: a recorded observation proving the fault reached its path. An ID
   absent from the run, run without its witness, or skipped because a
   prerequisite package is not closed in `work_packages.yaml` at the receipt's
   source revision makes the receipt `partial`. Edges no public observation
   can place (ADR-0380's prepare edges) are recorded as edge-hit counts and
   claim recovery only.
10. **Release binary only.** No `test-fixtures` build or in-product fault hook;
    fault controls belong to the orchestrator (ADR-0386).
11. **Schedule.** Four six-hour laps rotate variants so each scenario runs at
    least twice, except those the catalog marks once-only; saga, client, and
    MCP scenarios have explicit slots inside other families; a seeded random
    kill lands about every 30 minutes. Lap 4 ends its fault families at minute
    270; the last 90 minutes are fault-free, kill track included.
12. **History oracle.** Each operation records invoke and return on one
    monotonic clock, worker, language, node, database, key, idempotency key,
    input digest, result class, and the commit sequence, incarnation,
    contract version, and token returned (leadership epoch is not public). A
    typed error is `failed` or `unknown` by a table derived from SPEC. A per-key read returns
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
    - No follower inside its hold budget is answered `history_pruned`; no
      projection is invalidated by a prune; ANN results stay in scope and meet
      the declared recall against exact recomputation.
14. **Conversion oracle.** Every pre-conversion row is present and unchanged
    except declared deltas: the added `V2ToV3`, completion, and
    promotion-retirement facts, removed `Retired` registrations, and deleted
    below-anchor history. Public surfaces only: entities by export page
    hashes normalised only for declared manifest fields (conditional on
    WP-976's export probe), consumer checkpoints by consumer status, and
    outcomes by the same-key lookup of every recorded pre-phase operation.
    Outbox rows and audit facts have no public surface; ADR-0384's
    `convert-keeps-data` obligation on WP-976 proves them.
15. **Recovery bounds.** RPO is zero for every quorum-acknowledged write. In
    profile B, lag is induced before the fence; the excused range is derived
    by the oracle from the follower frontier observed before the fence, MUST
    be non-zero, and MUST equal the promotion receipt's. RTO is gated at
    ceilings for this machine shape, not service levels: 60 s automatic
    failover, including promotion validation on the long-running store; 30 s
    switchover pause; 120 s restart; 480 s restore into an empty replacement;
    45 minutes of upgrade outage, from the writer pause to the first
    quorum-acknowledged candidate write.
16. **Measurement.** Windows report exact maxima from a 1 microsecond to 120 s
    histogram with no overflow bucket; fault-free windows sustain the rates
    with p99 under 1 s; at most three retries per operation, each inside an
    observed fault window plus 60 s; resources stay inside the declared model
    (including the ANN cache limit); every error is typed and in the table.
17. **Classification.** The validator alone derives `qualifying`,
    `shake_down`, `partial`, `failed`, `invalid_host`, `interrupted`, or
    `over_budget`. Any oracle violation is `failed` whatever the host validity
    and is repeated only after a product change or a maintainer decision. Every
    attempt is registered in the evidence ledger before its machines exist and
    is counted. `invalid_host`, `interrupted`, `over_budget`, and a `partial`
    caused by anything but an unclosed prerequisite share one limit: at most
    two repeats per release candidate without a product change; a third needs
    maintainer approval. The receipt records the attempt number.
18. **Receipt and evidence.** A versioned receipt under
    `release/evidence/multi-node-endurance/` binds the clean revision, lock,
    artifact, binary, manifest, catalog, schedule, host-validity, provider,
    observation, action, history, and conversion digests, the checker, and
    the hardened shake-down receipt, with bounded summaries only. A failed
    run keeps its first violated invariant and a bounded history excerpt.
19. **Shake-down and freeze.** A 45-minute local profile runs every scenario
    once under both commit profiles, on a fresh candidate store until the
    pre-phase prerequisites close; its receipt is always `shake_down`, and a
    seeded ten-minute subset runs in the full battery. The full-catalog
    shake-down runs the pre-phase at full history size and refuses the
    freeze if it does not fit ADR-0386's pre-measurement deadline. Workload, catalog,
    schedule, thresholds, error table, resource model, and hardware inventory
    are frozen by digest before the qualifying run; an unmet threshold blocks
    the release and is not lowered.
20. **Requirements.** The acceptance commit adds END-012 to END-018 to SPEC
    with the design page wording at the accepted revision and, in the same
    commit, to this record's `requirements` and to the packages: END-012
    WP-975, END-013 WP-971, END-014 WP-974, END-015/016 WP-972, END-017
    WP-972 and WP-975, END-018 WP-971.

## Options considered

1. **Upgrade inside the 24-hour run:** rejected; it converts an empty store.
2. **Leadership epoch in command responses:** rejected; a product change for
   a check that incarnation plus the probe writer already covers.

## Consequences

- Replication, failover, migration, conversion, sagas, and MCP are qualified
  together for the first time, by a client-side history.
- Given up for cost: latency and RTO as service levels, long profile B.
- Buildable now: WP-971, WP-972, most of WP-973, and the "now" scenarios on a
  fresh candidate store; the pre-phase waits on WP-970, WP-976, and WP-977,
  and WP-975 on WP-950 to WP-960, WP-965 to WP-970, WP-976 to WP-979, and the
  ADR-0384 decision 19(a) projection packages.

## Standing design tests

- **Interface safety:** the campaign adds no product surface; fault controls,
  recording, and probes live outside the release binary.
- **Scale:** the history check is linear in recorded operations; receipts,
  action results, waits, queues, and diagnostics are bounded.

## Checks

- Validator self-test, oracle injected-defect tests, and a shake-down subset
  in the full battery; release-tag verification of the exact artifact.
