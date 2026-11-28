---
adr: "0406"
title: Archive Collection Reports Its Own Health Component
status: accepted
tier: surface
date: 2026-11-28
accepted: 2026-11-28
acceptance: 'maintainer, in session, 2026-11-28: exact text accepted as it stands at 1e345a0d2'
requires: [ADR-0182, ADR-0203, ADR-0404]
amends:
  - ADR-0182 and ADR-0404 Amendment 1 decision 1, by reporting a stopped or failing archive collector through a dedicated health component instead of the authoritative storage component.
supersedes: []
requirements: [AFC-016]
packages: [WP-999]
# The planned proof is part of pending requirement AFC-016, owned by WP-999.
obligations: []
review_triggers:
  - An archive collector failure is reported through authoritative storage, replication or scrub health, or is not reported at all.
  - The archive component exposes a path, name, frame, sequence, identity or diagnostic text.
---
# ADR-0406: Archive Collection Reports Its Own Health Component

## Context

`docs/backup-restore.md` says a failing archive collector "reports degraded
collector status", and ADR-0404 Amendment 1 requires an archive refused for
another release's format to be reported degraded. In production neither
happens. `ArchiveWorkersStatus::any_degraded` feeds only the base operational
status port, which the daemon wraps with the replication health executor, and
that executor never reads it. Wiring it into `AUTHORITATIVE_STORAGE` would
break ADR-0203 decision 5, under which that component is `DEGRADED` exactly
when a scrub has failed, and the `REPLICATION` component describes followers.
Archive collection is a separate background duty, as PostgreSQL's archiver
is reported apart from replication.

## Decision

1. **Component.** `admin.proto` `HealthComponentKind` gains
   `HEALTH_COMPONENT_KIND_ARCHIVE = 9`. It is reported only when at least one
   archive is configured.
2. **Status.** `HEALTHY` while every configured collector is running or
   retrying within its backoff without a failure recorded; `DEGRADED` while
   any collector reports a sink, collector, integrity, history-gap or
   unsupported-format failure. It is never `UNAVAILABLE`: archive collection
   never withdraws authoritative readiness, and serving continues.
3. **Aggregate.** A `DEGRADED` archive component yields aggregate
   `HEALTH_STATUS_DEGRADED`, as the other background components do. ADR-0203
   decision 5 is unchanged.
4. **No detail.** The component carries no path, archive or backup name,
   frame, sequence, identity or diagnostic text. The redacted `riffdb-archive-v1`
   diagnostics and ADR-0404 Amendment 1's `RDB-LOG-0004` event identify the
   archive and cause.
5. **Wiring.** The daemon's health executor reads the live collector status
   on every health request; it is never cached.

## Options considered

1. **Reuse authoritative storage:** conflicts with ADR-0203 decision 5.
   Rejected.
2. **Reuse replication:** archive collection is not a follower. Rejected.
3. **A dedicated component:** chosen.

## Consequences

- Operators and orchestrators see archive collection failures in health.
- One enum value; clients ignore unknown kinds as they do today.
- `docs/backup-restore.md`, the health reference and the generated client
  vectors change.

## Standing design tests

- **Interface safety:** a read-only status value with no detail; no selector
  or opt-out.
- **Scale:** one bounded scan of configured collectors per health request.

## Checks

- WP-999 boundary tests: a real daemon reports `ARCHIVE` `HEALTHY` with a
  running collector, `DEGRADED` after its sink fails and after a
  foreign-format archive stops it, and omits the component with no archive
  configured; authoritative storage stays `HEALTHY` throughout.
- `./scripts/check-generated`.
