---
adr: "0362"
title: Review Correctness at Query and Command Boundaries
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Delegated human approval (pre-release review remediation); exact text subject to pre-merge human review."
requires: []
amends: []
supersedes: []
requirements: [OQ-104, OQ-019, OQ-021, TXN-001]
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0362: Review Correctness at Query and Command Boundaries

## Context

A selected delete in a bulk decision omitted referential checks and cascade
mutations. Partition-set cursors could seek into the wrong root key on another
route. Fixed-type Decimal and Money ordering in materialized columnar queries
used the canonical wire bytes. Generated saga starts could create a private
idempotency key that callers could not retain for recovery.

## Decision

1. Evaluate the same proven restriction and cascade observations for a delete
   selected by a bulk decision. A selected refusal returns the existing
   declared outcome, and selected cascade descendants precede their parent
   mutation. Unselected branches leave entities and outcome unaffected. Check
   the complete supplied observation structure before interpreting any branch.
2. Retain existing partition-set plans. After explicit sort terms, order by
   normalized route and the unique root key. On uniform streams the root key
   follows the physical index order, including descending physical direction.
   Resume in the marker's route after its exact root, and use the complete
   order-group boundary when resuming in any other route. Keep the existing
   cursor value layout, binding and work limits. Keep logical mixed-direction
   merge ordering.
3. Compare Decimal and Money numerically within the column's declared decimal
   type and Money currency for range predicates, sorting and extrema. Keep
   durable encodings intact and segment pruning conservative for these types.
4. Require callers to supply and retain the saga start idempotency key in Go,
   Python and TypeScript facades. Keep normal commands and lifecycle controls
   on their existing policies. Reuse the same key for uncertain starts.
5. Limit a capability to eight active hosted MCP sessions within the existing
   per-listener session limit of 128. On either limit, return HTTP 429 without
   publishing a session identity. The capability recorded at initialization
   still owns the accepted session.
6. Evaluate writes with potential unique-key changes or inbound delete checks
   in submission order against the writer's transaction-local mutations. An
   entity-key independence check alone cannot authorize detached staging for
   those commands. Standard durability retains its existing group publication.
7. Keep a known failed compensation and its ledger available through resume
   and cancel. Neither control submits another compensation identity. A
   caller-supplied duplicate saga ID is a per-request conflict that does not
   roll back valid peers in the same saga write batch.

## Standing design tests

- **Interface safety.** A compiled delete cannot remove a referenced entity
   without following its declared policy. Pagination and numeric comparisons
   stay inside declared query scopes. Session quota consumes authenticated
   identity only. Applications own the keys required to recover saga outcomes.
- **Scale.** Preserve all plan, scan, collection, and session limits. Use exact
   physical seeks at the boundary instead of rereading an unbounded tie group.

## Checks

- The `decided_collection_delete` runtime tests cover selected versus
  unselected deletion, declared refusal, and ordered cascade effects.
- `handbook_uniform_and_minimal_partition_set_queries_compile_roles_authorize_and_paginate`
  verifies physical ties and cursor retries across routes in both directions.
- `decimal_and_money_predicates_order_and_extrema_are_numeric` asserts negative
  values across the zero boundary, sorting, MIN and MAX.
- `real_process_hosts_policy_filtered_mcp_and_stops_on_sigterm` observes HTTP
  session acceptance and capacity refusal against the real daemon.
- The generated saga clients prove input ownership, tagged Python values and
  the exact driver operation for each saga action.
- The command concurrency suite exercises the evaluation pool and a fixed
  writer schedule for competing unique writes and a cascade with a child
  delete. Both cases verify a deterministic losing outcome and exact replay.
- The daemon concurrency and restart test covers a duplicate saga ID mixed
  with valid peers and preserves the original failed compensation ledger.
