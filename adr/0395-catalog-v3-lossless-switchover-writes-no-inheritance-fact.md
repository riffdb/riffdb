---
adr: "0395"
title: Catalog V3 Lossless Switchover Writes No Inheritance Fact
status: accepted
tier: guarantee
date: 2026-11-23
accepted: 2026-11-24
acceptance: 'maintainer, in session, 2026-11-24: exact text accepted as it stands at 09139004d'
requires: [ADR-0325, ADR-0326, ADR-0353, ADR-0384, ADR-0387]
amends:
  - ADR-0326 decisions 1, 11, 15 and 18 by writing the inheritance fact, and allocating four administration items, only for a promotion that mints a new history incarnation; a lossless switchover writes no fact and allocates three (decisions 1 and 2).
  - ADR-0326 decision 10 by reaching the fact that minted an incarnation through a switchover anchor's control-record reference, keeping the lookup constant (decision 3).
  - ADR-0325 decision 2 by adding one optional field, 17, to the never-written `StoredPromotionAdministrationV2` (family 78, revision 2), present only on a lossless switchover (decision 3).
  - ADR-0384 decision 5 by reading "promotion" there as a promotion that mints a new history incarnation (decision 1).
supersedes: []
requirements: [REP-005, REP-011, STO-012, CVT-015]
packages: [WP-968]
# No deferred obligation: no proof exists before building. The planned proof
# is pending requirement CVT-015, owned by WP-968 and worded in decision 6;
# the acceptance commit adds it to SPEC.md, this record and WP-968.
obligations: []
review_triggers:
  - A promotion that keeps its history incarnation writes an inheritance fact, or one that mints a new incarnation omits it.
  - The item count of a promotion is chosen by anything other than the checked published lineage.
  - Cold validation reaches an incarnation's minting fact by anything other than a constant number of point reads.
  - A record family, attribution tag or digest is added, or a revision-2 field other than field 17 changes, to carry the distinction.
  - An existing frozen promotion wire vector changes, other than the regenerated legacy-framing column of the revision-2 promotion vector (decision 4).
---
# ADR-0395: Catalog V3 Lossless Switchover Writes No Inheritance Fact

## Context

ADR-0326 decision 15 makes every catalog V3 promotion write a source
inheritance fact immediately before its start, control and success records,
allocating four administration items, and decision 18 gives "the new V3
promotion construction" those four-item semantics. Decision 11's inheritance
owner refuses unless the successor history incarnation is higher than the
predecessor's, and its anchor binding must be a sequence-1 anchor. ADR-0353
decision 3 and SPEC `REP-005` and `REP-011` require a lossless switchover to
keep the history incarnation with a continuous anchor. On V3 those rules cannot
both hold, so a lossless switchover cannot be recorded. ADR-0384 decision 5
lists inheritance under "New incarnations" only. No V3 frame has shipped
(ADR-0384 decision 3), and no frozen promotion vector is a switchover.

The maintainer ruled on 2026-11-23 that a V3 lossless switchover keeps its
incarnation, so nothing is inherited: it writes no inheritance fact and only the
start, control and success items. Without a fact, though, a switchover anchor
names nothing, and after k switchovers the incarnation's minting fact would be
k hops away, breaking ADR-0326 decision 10's constant lookup. The maintainer
ruled the same day that the switchover's revision-2 control record carries a
fixed-size reference to that fact.

## Decision

1. **Which promotions inherit.** A catalog V3 promotion writes the ADR-0326
   inheritance fact, `Promotion` cause, if and only if its published history
   incarnation is higher than its source's: every promotion not requested as a
   lossless switchover (crash or quorum failover, `promote`, ADR-0387 `Fork`).
   Restore always mints a new incarnation; ADR-0326 decision 14 is unchanged.
   A lossless switchover (`DemotePrimaryToFollower`, `riffdb follower
   switchover`, ADR-0387 `switchover` with `Continue` at `S_handoff`) keeps
   the incarnation and writes no inheritance fact. The previous primary's own
   `Continue` re-designation also keeps it and writes no fact; it is not a
   Promotion transaction, and how it records its epoch step belongs to
   ADR-0387 (WP-983), not to decision 2. Decision 11's owner, its strict
   incarnation check and its sequence-1 anchor binding are unchanged; no
   same-incarnation inheritance variant exists.
2. **Item counts and the switchover record.** An inheriting promotion
   allocates four consecutive administration items after the applied head
   (inheritance, start, control, success), as ADR-0326 decision 15 states. A
   lossless switchover allocates three consecutive items after the applied head
   (start, control, success); the success link names the control row and the
   covered frontier ends at success. Its Promotion transaction is the continuous
   anchor at `applied + 1` of ADR-0353 decision 3. It changes no source
   allocator, registry, watermark, origin fact or inheritance fact. Its
   revision-2 control record carries, in field 17, a reference to the fact
   that minted its incarnation: the catalog origin fact (FreshV3, or the
   ADR-0384 conversion's cut fact) if the incarnation began there, otherwise
   the inheritance fact of the restore or promotion that minted it.
3. **Reference, lookup and reconstruction.** Field 17 is `optional
   StoredSourceInheritanceAdministrationV1.OriginReference incarnation_fact`,
   the existing family-86 message: `uint64 administration_sequence` (non-zero)
   and `bytes canonical_envelope_digest`, exactly 32 bytes of SHA-256 over the
   referenced fact's complete canonical envelope, at most 48 encoded bytes
   inside the unchanged 8 KiB payload cap. The native owner derives it from
   the predecessor history's current anchor, whose covered administration
   frontier names one row: a catalog origin or cut fact, or a restore
   inheritance fact, which is itself the minting fact; or a promotion's
   success row, whose control record is the row before it. A switchover
   control record's field 17 is copied; a failover's minting fact is its
   inheritance fact, three rows before its success row. Deriving the reference
   takes at most two point reads, plus the read of the referenced fact. The
   commit reads the referenced fact and checks its digest, database and
   incarnation in the same transaction; a decoded reference alone confers no
   authority. A later failover whose predecessor anchor is a switchover anchor
   reaches the minting fact the same way and takes the catalog origin from it
   (the fact itself, or an inheritance fact's `original_origin`), so its
   inheritance fact's origin reference costs at most three point reads,
   however many switchovers preceded it. The item count and the presence of
   field 17 are a pure function of the checked selection, never a caller
   input: the revision-2 decoder derives the lossless mode from
   `published_incarnation == source.history_incarnation()`, and
   `ReplicationPromotionSelectionV1::from_canonical_parts` accepts only the
   same incarnation or the next incarnation, each at the checked successor
   epoch. Field 17 is required on the same incarnation and refused on the
   next. Reconstruction rechecks the stored control sequence against the
   derived count, so a record implying the other count refuses as corrupt. No
   record family, revision, attribution tag or digest is added.
4. **Frozen bytes.** Field 17 changes the `StoredPromotionAdministrationV2`
   descriptor and so its schema hash. The compact encoding carries no schema
   hash, so every frozen compact vector stays byte-identical: the
   catalog-bound fencing vectors' one promotion vector is a four-item failover
   that omits field 17, so its payload and compact columns are unchanged. Its
   legacy V1-framing column embeds the schema hash and is regenerated, with
   the schema-hash fixture, the durable registry and schema-inventory lines,
   the durable-format manifest and the fixture-inventory digests; all go to
   human fixture review. This is compatible because no shipped store holds a
   revision-2 record: v0.2.5 registered the schema but writes revision 1 only
   (ADR-0384 decision 3). The admission and fence vectors, the V1/V2
   three-item promotion vectors, the inheritance record (family 86) and the
   external promotion receipt framing are unchanged. WP-968 adds one
   revision-2 switchover vector.
5. **Crash and retry.** The attempt's selection, and so its count, is fixed
   before any mutation and persisted in the external receipt; the reference is
   re-derived from the unchanged predecessor anchor. Retry and terminal
   reconciliation rebuild the same allocation and reference and compare them
   with the exact committed predecessor or successor of ADR-0326 decision 19;
   a retry never adds, drops or moves an inheritance item or reference, and a
   committed switchover is never reinterpreted as a failover or the reverse.
6. **Ownership and acceptance.** WP-968 implements this record with ADR-0326's
   promotion work. It owns one pending requirement, `CVT-015`, proved by the
   real-daemon test
   `catalog_v3_switchover_writes_no_inheritance_fact_and_failover_does`; the
   requirement's wording is:
   - `CVT-015`: On catalog V3 a lossless `riffdb follower switchover`, then a
     second one, MUST each commit a Promotion transaction with exactly start,
     control and success at the three administration sequences after the
     applied head, no inheritance fact, the history incarnation unchanged, a
     continuous anchor and a control record referencing the fact that minted
     the incarnation; a later failover promotion of the same store MUST write
     the inheritance fact naming the catalog origin and four items; and every
     store MUST restart and pass cold validation.

   The acceptance commit touches only `adr/**`, `work_packages.yaml` and
   `SPEC.md`: it sets this record accepted and adds `CVT-015` to its
   `requirements`; appends `CVT-015`, the text after the colon, after
   `CVT-014` in SPEC, where the existing `CVT-*` Appendix E row covers it;
   adds ADR-0395 to WP-968's `required_adrs` and `REP-011` and `CVT-015` to
   its `requirements`; and replaces "the four-item sequence of ADR-0326
   decision 15" in its objective with "the item sequence of ADR-0326 decision
   15 as amended by ADR-0395". Until then `CVT-015` appears in none of those
   files.

## Options considered

1. **Same-incarnation inheritance fact:** contradicts decision 11's strict
   check and sequence-1 anchor and inherits nothing. Rejected.
2. **New incarnation on switchover:** breaks `REP-011` cursor and delta-attach
   continuity. Rejected.
3. **No reference; walk back through switchovers:** lookup grows with the
   number of switchovers. Rejected.
4. **Fact only when the incarnation changes, reference on switchover:** chosen;
   one optional field on a never-written record, no new mechanism.

## Consequences

- V3 lossless switchover and its tests become implementable under WP-968; the
  pending tests move to its section of `fixtures/catalog-v3-leg/pending.txt`.
- V3 promotion records have two closed layouts selected by checked lineage.
- One optional field joins revision 2; no family, tag or digest is added,
  and only the revision-2 promotion vector's legacy-framing column and the
  derived schema fixtures are regenerated.
- Implementation notes for WP-968, not decisions: the revision-2 encoder's
  guard `inheritance_sequence().is_none() => corrupt`
  (`catalog_fencing_v2/promotion.rs`) is relaxed to decision 3's presence rule,
  a logic change only; and `promotion_cutover::receipt` takes the allocator
  preimage as `next(started_sequence)`, whereas a V3 four-item receipt needs
  `next(inheritance_sequence)`, the inheritance fact put and the revision-2
  encoder.

## Standing design tests

- **Interface safety:** no surface selects the item count, whether a fact is
  written or the reference. Operators choose switchover or promotion as today;
  switchover's drain, RPO-zero and fence preconditions are checked before the
  lineage that fixes the layout. Failover cannot skip the fact, and switchover
  cannot fabricate one or point at a fact it did not verify.
- **Scale:** at most one fixed-size fact and four items per promotion; a
  fixed 48-byte reference per switchover; cold lookup of an incarnation's
  minting fact is at most three point reads, and of the catalog origin at most
  four, independent of the number of switchovers.

## Checks

- Unit: V3 switchover allocates three items at `applied + 1..=applied + 3` with
  `inheritance_sequence() == None` and field 17 present; failover keeps the
  four-item and exhaustion vectors without field 17; the decoder refuses a
  present or absent field 17 against the lineage, a wrong digest, and a stored
  control sequence implying the other count; the widest switchover fits 8 KiB.
- Frozen vectors byte-identical; one new revision-2 switchover vector; the
  registry and schema-inventory diff reviewed.
- Real daemon: `CVT-015`'s two switchovers then failover, with process
  kills around each commit, plus the moved `refused_cutover` and
  `zero_downtime_evolution` switchover tests passing on the V3 leg.
  `auto_failover::a_sole_voter_elects_itself_after_its_primary_dies` is a
  failover test that WP-983 replaces; on the V3 leg it exercises the
  four-item path.
