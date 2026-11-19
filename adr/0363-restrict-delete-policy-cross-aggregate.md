---
adr: "0363"
title: Restrict Delete Policies Across Aggregate Namespaces
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: Maintainer delegated implementation and acceptance in the review session. Exact text remains available for human pre-merge review.
requires: [ADR-0253]
amends: []
supersedes: []
requirements: [TXN-001, TXN-042, ID-002]
packages: [WP-947]
obligations:
  - id: restrict-uses-referencing-namespace
    description: A same-route inbound reference in another aggregate blocks a restricted delete and the typed refusal is replayable.
    package: WP-947
    proof: restrict_delete_checks_the_referencing_aggregate_and_replays_its_refusal
review_triggers:
  - A restriction uses the target aggregate's namespace for a referencing index.
  - An incompatible route becomes a permissive or unbounded scan.
---
# ADR-0363: Restrict Delete Policies Across Aggregate Namespaces

## Context

The compiler already proves a shared partition route for declared references
and a complete reverse index for restricted deletes. A partition key also
encodes its aggregate identity. Looking up the reverse index under the
deleting command's aggregate could miss rows in a different aggregate.

## Decision

Re-encode the proven route under the reverse index owner's partition schema.
Derive the same exact range at discovery, generation validation, and runtime
evidence checking. Fail closed on a missing owner or inconsistent codec.
The relationship and command locality proofs remain authoritative.

## Options considered

Rejecting all cross-aggregate restrictions prevents the faulty scan but
would invalidate existing bundles and require applications to rebuild accepted
same-route contracts. Deriving the index namespace preserves those contracts
and uses the existing bounded reverse-index read.

## Standing design tests

- **Interface safety.** User input supplies neither the physical namespace nor
  a substitute range. A live reference still selects the command's declared
  refusal through the normal commit and idempotency path.
- **Scale.** The change re-encodes existing route components and retains the
  one-entry reverse lookup. It keeps the current IR and durable key encodings.

## Checks

The daemon test creates a vehicle and a work order in distinct aggregates,
then checks the declared refusal, exact replay, and continued presence of the
vehicle.
