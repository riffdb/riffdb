---
adr: "0366"
title: Lease and Commit Quorum Intersection
status: accepted
tier: guarantee
date: 2026-11-18
accepted: 2026-11-19
acceptance: Maintainer delegated implementation and acceptance in the review session. Exact text remains available for human pre-merge review.
requires: [ADR-0337]
amends: [ADR-0337]
supersedes: []
requirements: [REP-011]
packages: [WP-948]
obligations:
  - id: quorum-threshold-intersection
    description: Configurations with disjoint acknowledgement and election quorums, impossible acknowledgement counts, or ambiguous membership are refused.
    package: WP-948
    proof: automatic_failover_rejects_nonintersecting_ack_quorums_and_ambiguous_voters
review_triggers:
  - A local quorum can count duplicate voter hold identities or count peers outside its configured set.
  - A valid commit quorum can be disjoint from an election quorum.
---
# ADR-0366: Lease and Commit Quorum Intersection

## Context

The quorum membership consists of follower hold IDs. The primary is outside
that voter set. A floor-half lease misses intersection when the set has an
odd size. The configurable acknowledgement threshold could also miss it.

## Decision

For N checked, distinct configured follower voters, election certification
still needs floor(N / 2) + 1 votes. The source requires ceil(N / 2) voter
contacts and accepts a configured quorum acknowledgement count in the
inclusive range ceil(N / 2) through N. Either source quorum intersects every
strict election majority in that same set. Configuration rejects malformed
or duplicate entries and automatic failover with an empty set.

A deployment without configured voters can still use quorum acknowledgement
over registered followers. Its configuration supplies no election membership.
Local acknowledgement keeps its asynchronous durability semantics. The
existing directly authenticated primary fence remains available.

## Consequences

The configuration check enforces the arithmetic and the local membership
preconditions. Enrollment across peers, authenticated lease renewal, and
durable vote exclusion are separate conditions for quorum fencing. ADR-0358
specifies the outstanding lease protocol.

## Standing design tests

- **Interface safety.** Applications have no request option to alter a quorum,
  and command success keeps the durable acknowledgement requirement.
- **Scale.** Membership stays inside the existing bounded voter maximum.

## Checks

The daemon configuration test rejects malformed, duplicate, absent,
nonintersecting and unattainable voter configurations.
