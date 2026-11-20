---
adr: "0365"
title: Pre-Release Application and Operator Compatibility Repairs
status: accepted
tier: surface
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Delegated human approval (pre-release review remediation); exact text subject to pre-merge human review."
requires: []
amends: []
supersedes: []
requirements: [DX-005, DX-012, REP-001]
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0365: Pre-Release Application and Operator Compatibility Repairs

## Context

The release evaluation found failures in offline contract evolution, saga SDK
transport, role provisioning with attached followers, operator status, and
tokenized query paging.

## Decision

1. Compile a source-only migration successor against the explicitly retained
   predecessor whose lineage and version match the migration. Existing
   active-parent validation and exact application locks remain authoritative.
2. Generate synchronous and asynchronous Python saga calls using tagged input,
   an exact symbolic operation name, and an explicit lifecycle selector. Run
   all calls through the shared application service and protected driver
   catalog. Generate TypeScript transport cleanup. Retain existing domain
   operation names and allocate a distinct cleanup name when they conflict.
3. Omit an absent Python query parameter when its compiler-owned non-null
   default applies. Keep explicit nullable values. A cursor-paginated matching
   query can omit an offset binding and starts at offset zero.
4. Canonicalize capability JSON before building the strictly validated public
   request. Resolve saga CLI flags through the standard client configuration.
   Serve daemon help without storage or configuration access.
5. Expose database ID and leadership epoch together in authenticated health
   when observed in the same local history as the returned incarnation. Old
   peers may omit the additive member. Operator health and follower status
   use the same observation. It conveys no command or promotion authority.
6. Role provisioning accepts an exact primary readiness observation with
   healthy storage, catalog, and commit coordinator when only replication is
   degraded and follower acknowledgement proves zero application lag. The
   exception covers positive administrative lag and preserves alias and
   audience checks.
7. Preserve typed command outcome uncertainty on socket loss in Go and
   TypeScript. A replacement socket serves requests after identity verification.
   TypeScript bounds the connection and handshake and applies the caller's
   invocation deadline to local waits.
8. Escape contract-owned model identity and version constants for Go and
   Python source. Generated writes carry the exact original string values.

## Standing design tests

- **Interface safety.** These changes retain exact request identity,
  authorization, output redaction, cursor and budget checks, and typed
  failures. Generated calls cannot select daemon internals or bypass the
  checked application catalog.
- **Scale.** Normalization and output operate within existing message and
  workload limits. Role provisioning keeps its bounded readiness polling.

## Checks

Use the CLI authoring and subprocess tests, verified-TLS follower and
zero-downtime campaigns, generated-client fixtures, and SDK boundary tests.
