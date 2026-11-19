---
adr: "0360"
title: Exact Durable Projection Mean Accumulators
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Accepted under delegated review authority; exact text subject to human review before merge."
requires: []
amends: []
supersedes: []
requirements: [PRJ-001, PRJ-004]
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0360: Exact Durable Projection Mean Accumulators

## Context

The projection evaluator persists each rounded mean as its next input. A
sequence of individually rounded updates loses information even when a separate
count measure exists. Replaying the same algorithm reproduces the error.

## Decision

1. Introduce an additive, explicitly versioned private accumulator for each
   persisted mean measure. It carries the exact signed coefficient total,
   count of eligible values, and the resolved scalar domain including scale
   and currency where applicable. Key the accumulator by the same generation,
   group key, and stable measure ID as the state row. Use checked canonical
   fixed-width arithmetic wide enough for the maximum declared coefficient
   times the maximum count. Review the implementation of that arithmetic
   before making it a storage dependency.
2. Update totals and counts atomically with the row, generation frontier, and
   apply marker. Validate both the state encoding and the redundant public
   scalar rebuilt from it. Derive the public scalar only when writing or
   returning the row, with the existing declared rounding and nullable
   semantics. A count used for a different filter or measure is independent.
3. For older mean-bearing generations, rebuild exclusively from a complete
   proven authoritative event history or a compatible exact-accumulator
   checkpoint. Preserve older non-mean state. While rebuilding, report a
   typed projection-unavailable result for the affected generation. If required
   history was pruned, keep the affected generation unavailable and expose the
   bounded reason. Rounded historical averages cannot certify exact totals.
4. Bind the new version to projection validation and recovery. Old readers
   must refuse the encoding without advancing its state. Publish rebuilt
   generations only at the existing audited frontier cutover.

## Standing design tests

- **Interface safety.** Same events and measure definition produce the same
  typed mean across grouping, restart, and replay. Application callers have
  no access to accumulator internals or bypass for incomplete history.
- **Scale.** Fixed bounded metadata per mean cell. Reuse the existing replay
  bounds and generation checkpoints.

## Checks

Compare one commit containing several values with the same values split across
commits, including `1, 2, 3` and `10, 10, 10, 40`, signed values, fixed decimal
rounding, currency, absent values, overflow, and a separate filtered count.
Check atomic crash recovery, replay equivalence, old-reader refusal and complete
history versus pruned-history migration from pinned V1 fixtures.
