---
adr: "0368"
title: Preserve Row and Vector Authority in Subset Delegation
status: accepted
tier: guarantee
date: 2026-11-19
accepted: 2026-11-19
acceptance: Maintainer delegated implementation and acceptance in the review session. Exact text remains available for human pre-merge review.
requires: [ADR-0009, ADR-0111]
amends: [ADR-0111]
supersedes: []
requirements: [SEC-001]
packages: []
obligations: []
review_triggers:
  - Subset delegation can broaden the rows or vector evidence visible to a child.
  - A canonical row-policy principal fact changes without a separate policy proof.
---
# ADR-0368: Preserve Row and Vector Authority in Subset Delegation

## Context

Subset delegation could drop a row-policy grant, change the subject consumed
by a policy, remove fact values used under negation, or add vector inspection
authority. These changes can widen the child's effective data access.

## Decision

1. A row-policy-bound parent retains the extension and its exact principal ID,
   actor kind, role binding, and canonical facts in ordinary child creation.
   Policy bindings and their operation sets can narrow under the existing
   authorization checks.
2. Exact canonical facts are required even when the requested facts are a
   structural subset. Negation means structural fact shrinking does not prove
   policy attenuation.
3. Vector inspection targets and count posture must narrow the parent's
   checked vector extension. A parent without the extension supplies no
   vector inspection authority to the child.
4. Existing independent authority to administer capabilities still permits
   issuing separately authorized grants for other principals. Unbound subset
   delegation keeps its existing principal rules.

## Standing design tests

- **Interface safety.** Authorization and transaction-current rechecks use
  the same attenuation predicates. Application callers cannot remove protected
  policy context or add vector inspection by presenting a subset grant.
- **Scale.** Comparisons stay bounded by the existing canonical grant sizes.

## Checks

The daemon capability test exercises all five authority-widening attempts
and verifies that an otherwise identical, shorter-lived child is still issued.
