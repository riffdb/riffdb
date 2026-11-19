---
adr: "0358"
title: Quorum Lease Admission and Voter Exclusion
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: Maintainer delegated implementation and acceptance in the review session. Exact text remains available for human pre-merge review.
requires: [ADR-0337]
amends: [ADR-0337]
supersedes: []
requirements: [REP-002, REP-005, REP-006]
packages: []
# One entry per deferred obligation. `proof` is a test function name or a
# scripts/<name>; ./scripts/check-adr-obligations requires it to exist as a
# definition once the owning package is complete.
obligations: []
review_triggers: []
---
# ADR-0358: Quorum Lease Admission and Voter Exclusion

## Context

The primary lease tracker currently starts with synthetic voter contact and
can refresh it while the source polls or sends a frame. A disconnected voter
can promise a higher epoch while the primary still treats that voter as live.
Explicit promotion can also collect votes from a deployment that never enabled
lease-based source fencing. These cases leave two possible writers.

## Decision

1. Enable quorum fallback only for a primary and voters enrolled in one exact
   lease policy. Bind the policy to the database, history incarnation,
   leadership epoch, voter membership, registration generations, and lease
   timing parameters. Source and election quorums must intersect. For zero
   loss of quorum-acknowledged commands the commit quorum must also intersect
   every valid election quorum. Fresh startup and policy changes require new
   authenticated lease evidence before opening writable admission.
2. Bind renewal to a bounded primary challenge and the voter's authenticated,
   durable acknowledgement made under the same membership and epoch. A
   registered hold ID obtained from a stream cursor, an outgoing frame, stream
   audit, and transport activity convey no renewal authority. Idle renewals
   use the same acknowledgement path with the already validated applied point.
3. A voter records the exclusion before transmitting the acknowledgement. Vote
   admission checks exclusion and persists a higher epoch promise in the same
   serialized authority boundary. A voter also refuses renewal after promising
   a higher epoch. On restart it conservatively waits out the maximum possible
   surviving exclusion before voting unless durable evidence proves it ended.
4. Source validity ends at a conservative deadline derived from challenge
   submission time. Late acknowledgements cannot extend that challenge's
   deadline or resurrect a fenced epoch. Revalidate at authoritative write and
   linearizable-read safe points, including release of a locally durable
   result. A watchdog speeds availability reporting. The timing proof requires
   an explicit bound on elapsed-clock rate difference, including suspension
   behavior, and a corresponding conservative source and voter margin. Keep
   automatic fallback disabled in deployments that cannot establish this
   precondition.
5. Preserve promotion through a directly authenticated durable primary fence.
   Require participant evidence and an intersecting vote quorum for automatic
   and operator fallback. Keep end-user credentials and retry semantics intact.

## Standing design tests

- **Interface safety.** A request cannot opt out of lease checks. A local
  commit whose release cannot be proven remains outcome-unknown and retains
  same-key recovery. A loss of clock or membership evidence closes authority.
- **Scale.** Retain one bounded latest challenge and renewal per registered
  voter. Reuse the existing change-driven epoch and acknowledgement wakeups.

## Checks

Use real verified TLS relay barriers to withhold acknowledgements while
allowing source output, bind votes to an unexpired exclusion, and restart a
voter between exclusion and vote. Cover expiration immediately before admission,
stale acknowledgements and mismatched membership, an unleased source refusing
fallback, and successful direct-fence and quorum-fence recovery. Use a controlled
clock for simultaneous deadlines and process stops at durability boundaries.
