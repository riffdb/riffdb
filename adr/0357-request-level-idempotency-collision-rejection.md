---
adr: "0357"
title: Request Level Idempotency Collision Rejection
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Delegated human approval (pre-release review remediation); exact text subject to pre-merge human review."
requires: [ADR-0005]
amends: []
supersedes: []
requirements: [OUT-001, OUT-002, CTX-005, CTX-006, CTX-007]
packages: []
obligations: []
review_triggers:
  - A request's input or causation mismatch stops the coordinator.
  - A replay replaces provenance recorded by the original invocation.
  - Contradictory durable identity or transaction evidence is released as a replay.
---
# ADR-0357: Request Level Idempotency Collision Rejection

## Context

Two requests can both observe an unused idempotency key before the first
terminal commit. A later exact-key rejection must have the same outcome as a
sequential rejection. Causation is part of a contextual invocation and is
absent on an ordinary command request.

## Decision

1. A current request that collides with a durable admission for the same
   idempotency identity and exact plan receives the existing
   `IdempotencyKeyReuse` error when canonical input or causation differs. The
   competing request performs no application mutation and causes no readiness
   transition. This includes a late winner observed after a grouped request
   already passed admission.
2. An authorized request with matching input and causation replays the
   existing outcome or deterministic failure, preserving the original actor
   context and provenance even when retry metadata differs. Existing plan,
   partition, conflict, and immutable reservation verification remain in force.
3. Continue to fail closed on impossible durable transitions, out-of-scope
   identities, and inconsistent stored evidence. Preserve commit ordering and
   durable encodings.

## Options considered

1. **Stop on every mismatch.** A competing request could withdraw the
   coordinator through a normal duplicate-key race.
2. **Use the existing request-level error.** Sequential and grouped admission
   expose the same retry semantics and preserve the original terminal record.

## Consequences

- A contextual invocation's key cannot be reused for an ordinary command with
  the same input. The existing contextual retry resolves the original record.
- The classification uses the result of the existing exact lookup and needs
  no additional storage read or index.

## Standing design tests

- **Interface safety.** The current request still passes shared authorization
  before any outcome can be replayed. Rejection exposes no stored metadata.
- **Scale.** The classification performs a bounded comparison on the checked
  admission result under the existing conflict authority.

## Checks

- `grouped_same_key_different_input_is_a_request_rejection` controls a writer
  busy point, submits competing requests, and verifies continued progress.
- `contextual_causation_mismatch_rejects_only_the_request` verifies ordinary
  command rejection, exact contextual replay, and subsequent committed writes.
