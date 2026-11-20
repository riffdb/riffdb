---
adr: "0356"
title: Bounded RiffQL Set Type Nesting
status: accepted
tier: surface
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Delegated human approval (pre-release review remediation); exact text subject to pre-merge human review."
requires: [ADR-0051]
amends: []
supersedes: []
requirements: [RQL-001, RQL-005]
packages: []
obligations: []
review_triggers:
  - RiffQL accepts a set type whose recursive nesting exceeds the parser limit.
---
# ADR-0356: Bounded RiffQL Set Type Nesting

## Context

Recursive `Set` parameter types bypassed the parser's existing nesting limit.
A source well within the byte and token limits could exhaust the parser stack.

## Decision

1. Apply the existing inclusive 32-level parser limit to recursive `Set` type
   wrappers. Count both bounded and unbounded `Set` spellings.
2. Report `NestingTooDeep` (`RDB-QS006`) at the opening angle bracket of the
   first excess wrapper. Preserve the grammar version and encodings for
   sources within the limit.

## Standing design tests

- **Interface safety.** Source above the limit fails during parsing with a
  bounded, source-spanned diagnostic before catalog compilation.
- **Scale.** Recursive type parsing uses at most 32 nested set wrappers.

## Checks

- `nested_set_types_respect_the_parser_nesting_limit` observes the inclusive
  boundary and the diagnostic code, message, and exact source span.
