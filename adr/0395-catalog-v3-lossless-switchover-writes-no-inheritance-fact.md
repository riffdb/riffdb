---
adr: "0395"
title: Catalog V3 Lossless Switchover Writes No Inheritance Fact
status: proposed
tier: guarantee
date: 2026-11-23
accepted: null
acceptance: null
requires: [ADR-0326, ADR-0353, ADR-0384, ADR-0387]
amends:
  - ADR-0326 decisions 1, 11, 15 and 18 by writing the inheritance fact, and allocating four administration items, only for a promotion that mints a new history incarnation; a promotion that keeps its incarnation writes no fact and allocates three (decisions 1 to 3).
  - ADR-0384 decision 5 by reading "promotion" there as a promotion that mints a new history incarnation (decision 1).
supersedes: []
requirements: [REP-005, REP-011, STO-012]
packages: [WP-968]
obligations:
  - id: switchover-keeps-incarnation-without-inheritance
    description: On catalog V3 a lossless `riffdb follower switchover` commits a Promotion transaction with exactly start, control and success at the three administration sequences after the applied head, no inheritance fact, the history incarnation unchanged and a continuous anchor; a later failover promotion of the same store writes the inheritance fact and four items; both stores restart and validate.
    package: WP-968
    proof: catalog_v3_switchover_writes_no_inheritance_fact_and_failover_does
review_triggers:
  - A promotion that keeps its history incarnation writes an inheritance fact, or one that mints a new incarnation omits it.
  - The item count of a promotion is chosen by anything other than the checked published lineage.
  - A revision-2 promotion byte, attribution tag or record family changes to carry the distinction.
  - An existing frozen promotion wire vector changes.
---
# ADR-0395: Catalog V3 Lossless Switchover Writes No Inheritance Fact

## Context

ADR-0326 decision 15 makes every catalog V3 promotion write a source
inheritance fact immediately before its start, control and success records,
allocating four administration items, and decision 18 gives "the new V3
promotion construction" those four-item semantics. Decision 11's inheritance
owner refuses unless the successor history incarnation is higher than the
predecessor's, and its anchor binding must be a sequence-1 anchor. ADR-0353
decision 3, ADR-0387 decision 4 (`Continue`) and SPEC `REP-005` and `REP-011`
require a lossless switchover, and the previous primary's own re-designation,
to keep the history incarnation with a continuous anchor. On V3 those two rules
cannot both hold, so a lossless switchover cannot be recorded. ADR-0384
decision 5 lists inheritance under "New incarnations" only. No V3 frame has
shipped (ADR-0384 decision 3) and no frozen promotion vector is a switchover.

The maintainer ruled on 2026-11-23: a V3 lossless switchover keeps its
incarnation, so nothing is inherited; it writes no inheritance fact and only the
start, control and success items.

## Decision

1. **Which promotions inherit.** A catalog V3 promotion writes the ADR-0326
   inheritance fact, `Promotion` cause, if and only if its published history
   incarnation is higher than its source's: every promotion not requested as a
   lossless switchover (crash or quorum failover, `promote`) and every ADR-0387
   `Fork` designation. Restore always mints a
   new incarnation and keeps ADR-0326 decision 14 unchanged. A lossless
   switchover (`DemotePrimaryToFollower`, `riffdb follower switchover`, ADR-0387
   `switchover` with `Continue` at `S_handoff`) and the previous primary's own
   `Continue` re-designation keep the incarnation and write no inheritance fact.
   Decision 11's owner, its strict incarnation check and its sequence-1 anchor
   binding are unchanged; no same-incarnation inheritance variant exists.
2. **Item counts.** An inheriting promotion allocates four consecutive
   administration items after the applied head (inheritance, start, control,
   success) as ADR-0326 decision 15 states. A promotion that keeps its
   incarnation allocates three consecutive items after the applied head (start,
   control, success), with the success link naming the control row and the
   covered frontier ending at success, exactly as in the three-item layout. Its
   Promotion transaction is the continuous anchor at `applied + 1` of
   ADR-0353 decision 3. It changes no source allocator, registry, watermark,
   origin fact or inheritance fact: the facts that minted the incarnation remain
   its cold-origin evidence, and the revision-2 control record evidences the
   epoch step.
3. **Deterministic reconstruction.** The count is a pure function of the
   checked selection, never a caller input. `StoredPromotionAdministrationV1`
   derives it from the immutable attempt's published lineage; the family-78
   revision-2 decoder already derives the lossless mode from
   `published_incarnation == source.history_incarnation()`, and
   `ReplicationPromotionSelectionV1::from_canonical_parts` accepts only the
   exact switchover lineage (same incarnation, next epoch) or the exact
   successor lineage (next incarnation, next epoch). Reconstruction then
   rechecks the stored control sequence against that derived allocation, so a
   record whose stored sequence implies the other count refuses as corrupt. No
   record family, revision, wire field, attribution tag or catalog digest is
   added or changed.
4. **Frozen bytes.** The revision-2 wire schema, every existing frozen
   catalog-bound fencing vector (all failover, four items), the V1/V2 three-item
   promotion vectors, the inheritance record (family 86) and the external
   promotion receipt framing stay byte-identical. WP-968 adds one revision-2
   switchover vector beside them.
5. **Crash and retry.** The attempt's selection, and so its count, is fixed
   before any mutation and persisted in the external receipt. Retry and
   terminal reconciliation rebuild the same allocation from that selection and
   compare against the exact committed predecessor or successor of ADR-0326
   decision 19; a retry never adds, drops or moves an inheritance item, and a
   committed switchover is never reinterpreted as a failover or the reverse.
6. **Ownership and acceptance.** WP-968 implements this record with ADR-0326's
   promotion work. The acceptance commit sets this record accepted, adds
   ADR-0395 to WP-968's `required_adrs` and `REP-011` to its `requirements`,
   and replaces "the four-item sequence of ADR-0326 decision 15" in its
   objective with "the item sequence of ADR-0326 decision 15 as amended by
   ADR-0395". No new requirement ID is needed: `REP-005` and `REP-011` already
   state which promotions keep the incarnation, and `STO-012` covers the
   durable encoding.

## Options considered

1. **Same-incarnation inheritance fact:** contradicts decision 11's strict
   check and sequence-1 anchor, would need a new variant or revision, and
   inherits nothing. Rejected.
2. **Mint a new incarnation on switchover:** breaks `REP-011` cursor and
   delta-attach continuity. Rejected.
3. **Fact only when the incarnation changes:** chosen; uses the existing
   discriminant in durable bytes and adds no mechanism.

## Consequences

- V3 lossless switchover, ADR-0387 `Continue` and their tests become
  implementable under WP-968; the pending tests move to its section of
  `fixtures/catalog-v3-leg/pending.txt`.
- V3 promotion records have two closed layouts selected by checked lineage.
- No frozen byte, record family, wire field or tag changes.

## Standing design tests

- **Interface safety:** no surface selects the item count or whether a fact is
  written; operators choose switchover or promotion as today, and switchover's
  existing drain, RPO-zero and fence preconditions are checked before the
  lineage that fixes the count. Failover cannot skip the fact, and switchover
  cannot fabricate one.
- **Scale:** at most one fixed-size fact and four items per promotion;
  reconstruction is constant-time from one record.

## Checks

- Unit: V3 switchover allocates three items at `applied + 1..=applied + 3` with
  `inheritance_sequence() == None`; failover keeps the four-item and exhaustion
  vectors; reconstruction refuses a stored control sequence of the other count.
- Frozen vectors byte-identical; one new revision-2 switchover vector.
- Real-daemon V3 switchover and later failover (the obligation), plus the moved
  `refused_cutover`, `auto_failover` sole-voter and `zero_downtime_evolution`
  switchover tests passing on the V3 leg, with process kills around commit.
