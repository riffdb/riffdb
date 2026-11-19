---
adr: "0361"
title: REST Ingress Audit Identity and Admission
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: "Accepted under delegated review authority; exact text subject to human review before merge."
requires: []
amends: []
supersedes: []
requirements: []
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0361: REST Ingress Audit Identity and Admission

## Context

The public HTTP/JSON command and outcome entry point records the same audit
identity as hosted MCP. This makes legitimate operational and forensic usage
indistinguishable. REST also lacks the bounded authenticated caller limit used
by other ingress paths.

## Decision

1. Add one distinct REST ingress kind to the closed authoritative audit and
   provenance registry. Give it an additive encoding and regenerate the public
   and durable compatibility fixtures and catalog evidence. Preserve the
   interpretation of previously recorded gRPC, MCP and local ingress labels.
   Never guess a historical record's transport from the payload. Readers that
   cannot interpret the new kind must refuse it before using audit evidence.
2. Derive the kind from the authenticated transport handler. Callers have no
   way to set it via command input or metadata. Route REST through the same
   application service, current authorization, redaction and commit coordinator.
   Recheck any transport-specific capability policy to keep all previous REST
   restrictions explicit.
3. Place bounded caller admission after authentication and before application
   dispatch. Use the proven shared authenticated limiter semantics, keyed to
   database and verified caller scope, with bounded buckets and expiry. Use
   the same capacity response across named routes without disclosing alias or
   credential validity. Preauth bounds continue to protect parsing and auth.

## Standing design tests

- **Interface safety.** The ingress kind conveys no authorization. Application
  retries, outcome uncertainty and diagnostics retain their closed types. The
  source of older records is never inferred.
- **Scale.** Bounded per-listener and per-caller state with finite stale entry
  reclamation. Admission runs once per request before service dispatch.

## Checks

Run REST and MCP with the same authorized principal against one daemon and
verify distinct persisted audit/provenance identities. Test least authority,
private alias refusal, isolated quotas for authenticated callers, a mixed older
and new record chain after restart, and incompatible-reader refusal.
