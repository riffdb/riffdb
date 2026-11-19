---
adr: "0359"
title: Durable Replication Cutover Intent
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Accepted under delegated review authority; exact guarantee text requires human review before merge."
requires: [ADR-0310]
amends: [ADR-0310]
supersedes: []
requirements: [REP-005, REC-001]
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0359: Durable Replication Cutover Intent

## Context

Attachment currently changes authoritative storage before writing the node role
file. The caller-supplied successor receipt and connection settings are not
bound to one persisted intent across restart. An online format upgrade can
also stop after a source fence without enough durable information for the next
CLI invocation to resume the same campaign.

## Decision

1. Before source fencing in online upgrade, persist an operation journal under
   protected local custody. It names the exact source and candidate artifacts,
   operation and fence IDs, expected predecessor role and epoch, target
   registration generation, and the accepted candidate identity. Protect the
   referenced stage from ordinary orphan reclamation as soon as fence submission
   can have occurred. Retain bounded terminal outcomes for exact retries.
2. Before converting a demoted store, persist an exact attachment intent and
   validate preconditions against the local durable fence and phase-one role
   receipt. Authenticate the configured successor with its configured trust
   root and capability and retrieve the successor's exact promotion and
   registration proof over that connection. Compare the database identity,
   incarnation, predecessor history hash and dual frontier, fence and
   promotion operation IDs, successor epoch, and both hold bindings. Enforce
   existing protected file custody. A caller-provided receipt can select an
   operation for lookup. Authority comes from the configured peer and the
   matching local receipt. Treat a peer or custody change as a new operator
   decision before any conversion.
3. The startup owner reconciles the intent against the authoritative store and
   role file before publishing routes. An unconverted store can retry the
   verified conversion. A converted store can complete the role-file publication
   from the sealed intent and validate as a follower. Contradictory signatures,
   identities, frontiers, or role transition evidence quarantine the store.
4. Record each upgrade rename and containing-directory sync boundary using the
   same operation and artifact identities. Recovery may move the validated
   candidate into the next recorded name. Keep the fenced predecessor in
   protected custody until a verified terminal result and ordinary retention.
   Show operation IDs and the observed recovery phase in operator output.

## Standing design tests

- **Interface safety.** No user request activates a successor that lacks both
  local fence evidence and proof from the configured authenticated peer. Partial
  work resumes by exact identities and operation IDs. Retrying never creates a
  second primary or a different operation implicitly.
- **Scale.** Bound the number of in-flight intents, retained artifacts, and
  authenticated lookups. Reconciliation does not scan application history.

## Checks

Run process crash tests before and after the durable intent, store conversion,
role publication, each rename and directory sync, and final readiness. Exercise
an unbound receipt, wrong peer or hold proof, ENOSPC, a retry after ambiguous
fence completion, and reuse of an operation ID with different artifacts.
