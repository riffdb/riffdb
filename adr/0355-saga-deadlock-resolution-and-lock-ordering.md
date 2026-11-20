---
adr: "0355"
title: Saga Deadlock Resolution and Lock Ordering
status: accepted
tier: surface
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Delegated human approval (pre-release review remediation); exact text subject to pre-merge human review."
requires: []
amends: []
supersedes: []
requirements: []
packages:
- id: WP-899
  name: Resolve Saga Lock-Order Deadlock
  tier: surface
obligations: []
review_triggers: []
---
# ADR-0355: Saga Deadlock Resolution and Lock Ordering

## Context

Current saga execution in `saga_worker` exhibits an AB-BA lock-order deadlock during concurrent saga advancement and compensation phases. This deadlock violates the requirement for robust, crash-recoverable, and durable saga execution.

## Decision

1. Saga worker will implement a deterministic lock-ordering protocol for cross-partition saga steps.
2. All lock acquisition points will adhere to the ordered traversal of partition and entity keys defined in the saga execution graph.

## Standing design tests

- **Interface safety:** No deadlock is observable on the public API; all locking is strictly internal and deterministic.
- **Scale:** Lock acquisition complexity remains O(N) where N is the number of saga steps, independent of total system saga load.

## Checks

- Regression test confirming saga worker progress under high concurrency.
- Deterministic schedule check on saga lock ordering.
