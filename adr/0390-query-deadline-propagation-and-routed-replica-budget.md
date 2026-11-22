---
adr: "0390"
title: Query Deadline Propagation And Routed Replica Budget
status: accepted
tier: surface
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840'
requires: [ADR-0164]
amends: []
supersedes: []
requirements: [REP-004, OQ-079, OQ-080]
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0390: Query Deadline Propagation And Routed Replica Budget

## Context

REP-004 requires a follower to hold a `Causal` read until its applied frontier
reaches the token, and OQ-079 bounds that wait by the earliest of the request
deadline, cancellation, and a server-owned ceiling. A follower now waits up to
that ceiling (10 seconds) for an authoritative `read_after_commit` floor. The
first-party clients did not send their deadline (Tonic's endpoint timeout is
local only), so the server could not see it, and `StableApplicationClient`'s
read-replica routing sent a `read_after_commit` query to a lagging replica that
then held it for the full ceiling before the client fell back to the primary.
A routed read exists to be cheap; the primary always has an acknowledged commit
visible, so a long replica wait buys nothing.

## Decision

1. `StableApplicationClient` gives every named or generated query one logical
   deadline: the earlier of its request timeout (30 seconds by default, or the
   value passed to `connect_verified_tls_with_request_timeout`) and any deadline
   the caller's metadata already carries. Every attempt of that query sends the
   time remaining as the standard gRPC `grpc-timeout` header.
2. The driver host sets each query invocation's `deadline_millis` as that
   metadata deadline, so Go, TypeScript and driver-socket Python queries carry
   the caller's deadline to the server. The Python native client is a
   `StableApplicationClient` and inherits decision 1. Commands are unchanged.
3. When `StableApplicationClient` routes a query with a `read_after_commit`
   floor to configured read replicas, all replica attempts together get
   `min(remaining / 4, 250 ms)`, enforced both as the replica request's
   `grpc-timeout` and as a local bound. A freshness miss, a deadline at the
   replica, or the end of that share falls back to the primary with the
   remaining deadline. Queries without a floor, cursor-pinned continuations,
   and queries sent directly to a follower keep the full deadline.
4. The 250 ms cap is a code constant. In the local release shake-down a
   caught-up follower answered causal reads in 48 ms at the median; the cap
   covers that with fivefold headroom while bounding the extra latency a
   lagging replica adds to a routed read.
5. `CallMetadata::with_request_deadline` is a hidden first-party adapter hook.
   It can only shorten a deadline already set.

## Standing design tests

- **Interface safety:** an application cannot lengthen the server's freshness
  wait, choose the replica share, or weaken a floor: the deadline only shortens,
  the share is fixed, and a replica miss falls back to the primary rather than
  returning a lower snapshot. No public type gains a field.
- **Scale:** each routed read adds at most 250 ms of replica time; the
  follower's parked waiters stay bounded (256) and are released on the replica
  request's deadline or cancellation, so routed traffic cannot accumulate
  long-parked waits on a lagging follower.

## Checks

- `follower_read_after_commit_waits_for_its_applied_frontier` in
  `tests/replication_follower/causal_query_wait.rs`: a routed
  `read_after_commit` query with the follower's apply held returns the fresh
  row from the primary within the replica share plus the primary read time,
  and the replica attempt is proven parked first (RED at 10.0 s without this
  decision).
- `request_deadline_only_shortens_and_is_sent_as_grpc_timeout` and
  `elapsed_and_distant_deadlines_stay_within_the_wire_format` in the Rust
  client's metadata tests, and
  `routed_replica_share_is_a_quarter_capped_at_the_freshness_wait`.
