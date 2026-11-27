---
adr: "0402"
title: A Tied Latest Designee Continues Instead Of Being Forked
status: accepted
tier: guarantee
date: 2026-11-27
accepted: 2026-11-27
acceptance: 'maintainer, in session, 2026-11-27: exact text accepted as it stands at 0a5c59f81'
requires: [ADR-0387]
amends:
  - ADR-0387 decision 6(c) and annex 4.2, by permitting one transfer to the latest designee when its report ties the leader's at the top of the ranking, so that it can designate itself by `Continue`. Every other ranking, lineage, transfer and fork rule stands.
supersedes: []
requirements: [CPC-004, CPC-006]
packages: [WP-983]
# The proof is planned in WP-983 and registered at acceptance as a package-owned
# pending requirement if it does not exist by then.
obligations: []
review_triggers:
  - A transfer is sent to a node that is neither strictly ahead nor the tied latest designee, or more than one tie transfer is sent in a term.
  - A tied latest designee is passed over for a `Fork` while its report is sealed in the term.
---
# ADR-0402: A Tied Latest Designee Continues Instead Of Being Forked

## Context

ADR-0387 decision 6(c) and annex 4.2 rank sealed frontier reports and transfer
leadership only to a report strictly ahead; otherwise the leader drains and
designates itself. `Continue`, which keeps the incarnation, is allowed only for
the latest designee (decision 4). WP-983's review found the consequence: in a
quiet cluster every head is equal, so after any leadership blip the new leader
ties with the latest designee and designates itself by `Fork`. Under local
acknowledgement a `Fork` is not automatic (decision 9), so the driver stops at
`Operator`, and the cluster stays without a writable primary until an operator
acts, although the live latest designee could simply have continued. Under
quorum with automatic failover the same tie mints a needless new incarnation.
etcd and other Raft systems move leadership to the preferred member with an
explicit transfer in exactly this case.

## Decision

1. **Prefer the latest designee among ties.** When the latest designee's
   report is sealed in the term and ties the top of the ranking (equal epoch,
   sequence and hash, and equal prepared-cutover rank if any), it is the
   chosen designee. If the leader is that node, it drains and designates
   itself by `Continue`.
2. **One tie transfer.** Otherwise the leader waits for the designee's control
   log to match its own and transfers leadership to it, exactly as for a
   report strictly ahead. This is the only transfer to a node that is not
   strictly ahead. The new leader is the latest designee, chooses itself under
   decision 1 and sends no further transfer, so the transfer chain still ends.
3. **A failed tie transfer** is abandoned and reports are collected again in a
   new term, as annex 4.2 already requires. If the latest designee no longer
   reports, the ranking proceeds without it and decision 9 governs any `Fork`.
4. **Unchanged.** Ranking order, the lineage rule, the prepared-cutover rank,
   the fork-range rule, the drain before designation, and the remaining text
   of decision 6 and annex 4.2.

## Options considered

1. **Keep "strictly ahead" and tie to the leader:** a quiet local-acknowledgement
   cluster needs an operator after every leadership blip. Rejected.
2. **Let the leader append a `Continue` naming another node:** breaks
   decision 4 (a designee designates at its own drained head) and the apply
   refusal of a `Continue` for anyone but the latest designee. Rejected.
3. **One transfer to the tied latest designee:** chosen; one bounded extra
   step using the existing transfer path.

## Consequences

- A leadership blip in a healthy cluster ends with the same primary and the
  same incarnation under every policy.
- At most one extra leadership transfer per term; transfer termination holds.
- No durable format, public surface or SPEC text changes.

## Standing design tests

- **Interface safety:** no surface changes; designation stays internal to the
  control plane.
- **Scale:** at most one additional transfer per term, bounded by the existing
  transfer deadline.

## Checks

- WP-983 tests: a three-voter local-acknowledgement cluster whose leader
  changes with equal heads keeps its primary by `Continue` with no `Operator`
  outcome, and under quorum with automatic failover keeps its incarnation; a
  dead latest designee still yields the existing `Fork` or `Operator` outcome.
- `./scripts/check-adr-form`.
