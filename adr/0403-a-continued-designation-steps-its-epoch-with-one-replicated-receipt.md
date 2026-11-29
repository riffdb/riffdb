---
adr: "0403"
title: A Continued Designation Steps Its Epoch With One Replicated Receipt
status: accepted
tier: guarantee
date: 2026-11-27
accepted: 2026-11-27
acceptance: 'maintainer, in session, 2026-11-27: exact text accepted as it stands at 1657ce3fa; Amendment 1 accepted in session, 2026-11-29, exact text as it stands at b78853fde'
requires: [ADR-0387, ADR-0384, ADR-0395, ADR-0399]
amends:
  - ADR-0387 decisions 4, 5, 6(a) and 10 and annex 4.1, 4.2 and 4.6, by defining how a `Continue` designee reaches its designated epoch and what a frame's epoch means; decision 4's "[R]" note is corrected.
  - ADR-0384 decision 3, by raising catalog V3's source count from 36 to 37 for the `EpochStep` attribution.
  - ADR-0405 decision 10, by Amendment 1 here: the history-bearing promotion receipt vectors change once for the retained-floor epoch.
supersedes: []
requirements: [CPC-027]
packages: [WP-983]
# The planned obligations are registered at acceptance as pending requirement
# CPC-027, owned by WP-983, until their proofs land.
obligations: []
review_triggers:
  - A store's lineage epoch changes other than at a promotion anchor, a restore anchor or an epoch-step receipt, or a follower raises its epoch from a frame header.
  - An epoch step is written off the designation's anchor, by a non-designee, more than once per incarnation and epoch, or with admission open.
  - Any path still assumes a successor epoch is the source's epoch plus one.
---
# ADR-0403: A Continued Designation Steps Its Epoch With One Replicated Receipt

## Context

ADR-0387 decision 4 sets a designation's epoch to the epoch base plus its term,
and decision 5 admits writes only when the node has applied its own designation
at that epoch. `Continue` keeps the incarnation, and decision 4 says V3 frames
already bind the epoch. WP-983 found the gap: only a frame header carries an
epoch; receipts and the history hash do not, and the store's lineage epoch (the
`leadership_epoch/v1` meta key, the history-state lineage and the Active
admission lineage) moves only at a promotion or restore anchor, fixed at +1. No
operation moves a live primary to base + t while it keeps its incarnation, so
under a control plane no primary can ever admit a write, the seed's first
designation included. Deriving the epoch from control state alone is unsafe: a
continuing primary's later writes would rank off its own lineage, a lagging
follower raising its epoch from frame headers would outrank a holder of
quorum-acknowledged commits (Raft's figure-8 case), and restart would reuse an
epoch. Raft and etcd solve this with a no-op entry in the new term; TiKV and
CockroachDB replicate epoch and lease changes as log commands.

## Decision

1. **Receipt epoch.** A receipt's epoch is the epoch of the nearest boundary
   at or below it: a promotion anchor, a restore anchor or an epoch-step
   receipt. A store's lineage epoch (meta `leadership_epoch/v1`, history-state
   lineage, follower-state lineage, Active admission lineage) always equals its
   tail receipt's epoch and moves only in a boundary's own transaction.
   Frontier reports carry it.
2. **Step shape.** On catalog V3 only, an epoch step is a receipt with
   attribution `EpochStep` (37) whose only mutations are one Audit put of
   `StoredEpochStepAdministrationV1` at the next administration sequence and
   the administration allocator update. The record holds database id,
   incarnation, from-epoch, to-epoch, predecessor sequence and history hash,
   and a designation digest (SHA-256 over cluster id, designation epoch, anchor
   and reports digest); no clock or random value.
3. **Who writes it, and when.** A node whose applied latest designation is its
   own `Continue` at E, including the seed's first designation, writes exactly
   one step from its lineage epoch e < E to E, through the coordinator under
   the writer lock, with admission closed, its predecessor equal in sequence
   and hash to the designation's anchor. Leadership, the applied designation
   and the vote cell are rechecked at E before commit. It is refused with no
   byte written when the tail is not the anchor, the lineage epoch is at or
   above E, the incarnation differs, admission is fenced, or the store is an
   attached follower; a refusal admits nothing and the node gives up the term.
4. **Admission.** Decision 5's condition also requires the store's lineage
   epoch to equal base + t. The coordinator's data epoch is read from the store
   at open and after the step commits, never from control state.
5. **Restart.** A node whose own applied latest designation is `Continue` at E
   does nothing if its lineage is E with that step retained, writes the step if
   its lineage is below E and its tail is the anchor, and is otherwise refused
   as in decision 3. At most one step exists per (incarnation, to-epoch).
6. **Frames.** A V3 frame header's epoch is the sender's lineage epoch and may
   exceed the epoch of the receipts it carries. A follower or archive consumer
   accepts a frame of its database, incarnation and catalog whose epoch is at
   or above its lineage epoch and not below its vote's epoch, and refuses
   others. It changes its lineage only by applying a step whose from-epoch is
   its lineage epoch and whose to-epoch is at or below the frame's epoch. A
   promotion or restore anchor inside a frame is refused; those are crossed
   only by the existing anchor advance or bootstrap. A source stream pinned at
   e ends at the step and reopens at E without changing its anchor.
7. **No re-attachment for `Continue`.** Followers reconnect with no bootstrap,
   anchor advance or U6 work. `Fork` and switchover write no step; their
   promotion anchor is the boundary, at the designated epoch.
8. **No +1 anywhere.** Promotion selection, promotion and demotion cutover
   admission and the switchover anchor advance take the designated epoch and
   refuse any epoch not above the source's. This closes ADR-0387's U2.
9. **Validation, backup and restore.** Retained-history and cold validation
   accept the step shape on catalog V3 only, require each step's from-epoch to
   equal the previous boundary's epoch and its to-epoch to be greater, and
   require the lineage epoch to equal the latest boundary at or below the
   tail, otherwise `CorruptData`. Backups carry steps as history; archive and
   point-in-time replay apply them as in decision 6; restore still mints a new
   incarnation.
10. **Inheritance.** A step writes no ADR-0384 inheritance fact and moves no
    anchor; a later promotion names the stepped lineage (ADR-0395 decision 1).
11. **Format.** The catalog V3 source count becomes 37 under the unchanged V3
    digest. The record registry, frame vectors and new-family vectors are
    regenerated for human fixture review. Stores from earlier main builds are
    refused by the exact-registry check, as ADR-0399 already requires; its
    marker pair is unchanged because no V3 frame has shipped.
12. **Correction.** ADR-0387 decision 4's "[R]" note means: V3 frame headers
    bind one epoch; receipts and the history hash do not.
13. **Requirement.** The acceptance commit adds `CPC-027` to SPEC: "A
    `Continue` designee MUST reach its designated epoch only by one epoch-step
    receipt at its designation's anchor, written with admission closed, before
    it admits a write; followers, archives and restores MUST change epoch only
    by applying that receipt, and a lagging follower MUST report its old epoch
    until it does."

### Amendment 1: the history records the epoch at its retained floor (accepted 2026-11-29)

Decision 9 requires the retained step chain to reach the lineage epoch, but
once reclamation removes the boundary below `minimum_resume` no retained
receipt says which epoch the chain starts from, so a history whose lineage
epoch was raised with no retained step still validated. Raft's snapshot
metadata solves the same problem by recording the last included term. WP-983
added the field; its review found that this changes bytes ADR-0405 decision
10 says stay identical.

1. **Field.** `StoredChangelogHistoryStateV3` gains `minimum_resume_epoch`
   (field 8): the boundary epoch in force at `minimum_resume`, including a step
   at that receipt. Decode refuses 0 or an epoch above the lineage epoch.
2. **Maintenance.** Restore, promotion, demotion and fresh anchors start it at
   their lineage epoch; `advance`, the epoch step and successors preserve it;
   every reclamation recomputes it over the receipts it removes, and the
   journaled reclamation proof is refused when it disagrees.
3. **Validation.** The retained walk starts its step chain at that epoch; the
   receipt at `minimum_resume` must step to it, each later step must start
   from the epoch reached, and the walk must end at the lineage epoch, or the
   history is `CorruptData`.
4. **Format.** The history record bound rises from 281 to 292 bytes, and the
   promotion receipt writes the source history's epoch after its points, so
   ADR-0405 decision 10's "fence-variant vectors stay byte-identical" and
   "versions 1 and 2 are unchanged" are superseded for this field only: the
   history-bearing vectors are regenerated once for human fixture review, with
   no version bump, and `release/version-topology-v1.json` records the break.
   Earlier main-built stores are refused by the exact-registry check (ADR-0399).

## Options considered

1. **Derive the epoch from the applied designation:** misranks a continuing
   primary, lets a lagging follower outrank a quorum holder, and reuses an
   epoch on restart. Rejected.
2. **Continue as a self-switchover promotion:** contradicts ADR-0395 decision
   1 and adds a promotion record per term. Rejected.
3. **Meta-only lineage rewrite:** no in-history boundary, so lagging followers
   rebootstrap after every leadership change. Rejected.
4. **A replicated epoch-step receipt:** chosen; Raft's no-op entry.

## Consequences

- Writes are admitted under a control plane; a leadership change keeps the
  primary's followers attached.
- One small receipt per `Continue`; one new attribution and record family.
- Frozen catalog V3 vectors change once, before any V3 release.

## Standing design tests

- **Interface safety:** no public surface changes; the step is internal and
  fail-closed.
- **Scale:** one bounded receipt per designation; validation stays linear in
  retained history.

## Checks

- Storage: the step commits atomically at the anchor and is idempotent and
  refused off anchor; a lagging follower reports its old epoch until it
  applies the step; frames below a lineage or vote epoch and anchors inside a
  frame are refused.
- Model (riffdb-sim): `Continue`, a lagging voter, primary death; the designee
  holds every quorum-acknowledged commit, and a header-raised epoch is caught.
- Real daemons: the first write at base + 1 after cluster init; a continued
  primary keeps writing after a leadership blip without re-attachment; a
  primary killed between designation and step steps once on restart; backup
  and archive replay across a step; U2 sites accept E > e + 1 and refuse
  E ≤ e.
