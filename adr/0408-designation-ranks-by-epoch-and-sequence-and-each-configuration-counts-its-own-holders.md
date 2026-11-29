---
adr: "0408"
title: Designation Ranks By Epoch And Sequence And Each Configuration Counts Its Own Holders
status: accepted
tier: guarantee
date: 2026-11-28
accepted: 2026-11-29
acceptance: 'maintainer, in session, 2026-11-29: exact text accepted as it stands at f47f2724e'
requires: [ADR-0387, ADR-0402, ADR-0403, ADR-0405]
amends:
  - ADR-0387 decision 6(c), by ranking reports by (epoch, sequence) and the prepared-cutover rank with no lineage precedence; decision 6(d) and annex section 5, by the proof in decision 5 here; decision 8 and annex 4.4, by counting the primary as a holder only in a configuration whose voter it is; and annex 4.2, by decisions 1 to 3 here.
  - SPEC CPC-004, by replacing its lineage-precedence property (decision 6).
supersedes: []
requirements: [CPC-004]
packages: [WP-983]
# The planned proof is part of pending requirement CPC-004, owned by WP-983.
obligations: []
review_triggers:
  - A designation, transfer choice or designee check orders reports by anything other than (epoch, sequence) and then the prepared-cutover rank, or lets a lineage test put a lower report ahead.
  - A release or the membership barrier counts the primary as a holder in a configuration it is not a voter of.
  - A node writes a history receipt at an epoch below the epoch its vote maps to.
---
# ADR-0408: Designation Ranks By Epoch And Sequence And Each Configuration Counts Its Own Holders

## Context

WP-983's explored-schedule model (`riffdb-sim`, `control_plane_schedule.rs`)
found two schedules that break ADR-0387 decision 6(d), "the designee holds
every quorum-acknowledged commit", under the accepted rules. An independent
replay confirmed both against the annex text and the production ranking code.

*Lineage precedence.* Three voters, K = 1. Primary 0 writes to 56; voter 2
holds to 36, so commit 34 is released with holders {0, 2}; voter 1 is at 33.
Majority {1, 2} designates 2 by `Fork` at (1,36); it promotes, writing (3,37),
and is later designated `Continue` at (3,37). Voter 2 is then cut off. In the
next term majority {0, 1} reports 0 at (1,56) and 1 at (1,33). Annex 4.2 rules
0 off the latest lineage, since its frame 37 differs from the anchor's, and 1
on it as a prefix, so 1 is designated and commit 34 is lost. Section 5's last
step, "reports on the latest lineage outrank others", assumes the holder h is
on that lineage; a holder carrying an unreleased divergent suffix is not. The
CPC-004 property "a report off the latest designated lineage MUST never outrank
one on it" forces the loss. The model hit this in about 2% of failover runs.

*Joint configuration.* With joint configuration [{0,1,2},{1,2,3}], node 0, a
voter of the old half only, is designated and releases 84 with K = 1 per
configuration; voter 2's acknowledgement counts in both halves, so the holders
are {0, 2} and only 2 is in {1,2,3}. The final entry {1,2,3} commits, and a
later majority {1, 3} holds no copy. Section 5's "acknowledged by K voters of
the new configuration" gives K holders there, not K + 1, whenever the primary
is not its voter. Raft counts the leader only in configurations it belongs to.

## Decision

1. **Ranking.** Designation, the transfer choice and the `cluster promote
   --target` designee check order reports by (epoch, sequence), then by the
   prepared-cutover rank only between reports of equal epoch, sequence and
   history hash (annex 4.2, unchanged). No lineage test reorders reports.
   Equal (epoch, sequence) with different hashes still fails closed. This is
   Raft's election restriction: one writer per epoch and hash-chained frames
   make (epoch, sequence) name one history.
2. **Designation kind.** Whether the chosen designee is `Continue` or `Fork`
   stays ADR-0387 decision 4 with ADR-0402 and ADR-0405 decision 7. A designee
   whose report is beyond its own latest designation's anchor at that
   anchor's epoch is the latest designee at its drained head: it is designated
   again at that head, and ADR-0403 decision 3 applies to the new anchor.
3. **Lineage keeps its other uses.** The common-prefix fork point and suffix
   truncation (annex 4.6), re-attachment (U6) and the ADR-0405 evidence checks
   still use lineage. Automatic truncation still requires every discarded
   epoch to have been designated under quorum (4.8).
4. **Each configuration counts its own holders.** A release, and the barrier's
   wait for target T, require in each configuration counted K + 1 holders
   among its voters: the primary counts only when it is a voter of that
   configuration, so a configuration without it needs K + 1 acknowledging
   voters. K is still the current epoch's designation's; decision 8's bound on
   K is unchanged.
5. **Proof of 6(d).** Let c, of epoch e, be released, and D a designation at
   term t > e from majority M of every configuration. By decision 4 each
   configuration that counted the release has K + 1 holders among its voters,
   and the barrier carries this to every later configuration (4.4), so some
   holder h is in M; by 4.1 h's report is at or above (e, c.seq). Let d be the
   designee, so d ranks at or above h. If d's epoch is e, d is on e's
   single-writer chain at or above c.seq and holds c. If it is E > e, d's
   history is the anchor of E's designation followed by E frames; by induction
   on designations that designee held every commit released below E, c
   included, so d holds c. Frames of epoch e beyond any later anchor were
   never quorum-acknowledged: a voter refuses frames below its vote (4.1).
6. **Requirement.** The acceptance commit restates in `CPC-004` the clause "a
   report off the latest designated lineage MUST never outrank one on it" as
   "the designee MUST rank at or above every report its designation used by
   (epoch, sequence)", and adds after "every designee MUST hold every
   quorum-acknowledged commit" the words "including across joint
   configurations whose voters exclude the primary". The annex 4.2, 4.4 and
   section 5 text is replaced by decisions 1 to 5 in the same commit.
7. **Frozen frontier, restated.** A node writes no history receipt at an epoch
   below the epoch its vote maps to (annex 4.2, "voter frontiers are frozen
   once they vote"). A restarted `Continue` designee whose lineage is below
   its designated epoch writes its epoch step before any other receipt, or
   nothing.

## Options considered

1. **Keep lineage precedence and rank an off-lineage report at its common
   prefix with the anchor:** safe, but a report would have to carry its hash
   at the anchor's sequence, and the designee would truncate before
   designating. More machinery for the same result. Rejected.
2. **Make a node that is not a voter of every configuration ineligible as a
   designee:** closes only the joint case, and shrinks the candidates during
   every change. Rejected.
3. **A barrier before the final joint entry:** adds a wait to every change and
   still leaves the release count wrong while joint. Rejected.
4. **Rank by (epoch, sequence) and count holders per configuration:** chosen;
   the Raft election restriction and joint-consensus counting.

## Consequences

- No quorum-acknowledged commit is lost in either schedule; the proof no longer
  depends on lineage membership.
- A deposed primary holding a released commit and an unreleased suffix can be
  designated; the other members' later epochs are then truncated under 4.6
  and 4.8, which costs nothing released.
- While a configuration excludes the primary, a release needs one more
  acknowledgement there.
- The restart path from a kill between designation and step writes its step
  first, closing the stall WP-983's real-daemon test found.

## Standing design tests

- **Interface safety:** no public surface changes; the change is to internal
  ranking and counting, both fail-closed.
- **Scale:** ranking stays a comparison of bounded reports; at most
  `MAX_CONTROL_MEMBERS_V1` reports per designation.

## Checks

- Model (riffdb-sim): both schedules above pinned by seed and passing; the
  section 5 exemption removed; negative controls `LineagePrecedence` and
  `PrimaryCountedOutsideConfiguration`, each caught by "the designee lacks
  released"; the exploration seed bases include both found seeds.
- Replication: `report_lineage` no longer affects ranking; a unit test ranks a
  report beyond the anchor at the anchor's epoch above a lagging prefix, and
  one counts a configuration without the primary at K + 1.
- Real daemons: `a_primary_killed_between_designation_and_step_steps_once_on_restart`
  passes with one step and no receipt at the old epoch after the vote moved.
