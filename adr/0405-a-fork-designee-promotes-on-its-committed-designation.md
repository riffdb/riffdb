---
adr: "0405"
title: A Fork Designee Promotes On Its Committed Designation
status: accepted
tier: guarantee
date: 2026-11-28
accepted: 2026-11-28
acceptance: 'maintainer, in session, 2026-11-28: exact text accepted as it stands at cab4ce0e5; Amendment 1 accepted in session, 2026-12-04, exact text as it stands at 002369322'
requires: [ADR-0072, ADR-0325, ADR-0326, ADR-0384, ADR-0387, ADR-0395, ADR-0399, ADR-0402, ADR-0403]
amends:
  - ADR-0387 decision 4, by designating a latest `Fork` designee that has not reached its epoch again by `Fork`; decision 12, by refusing before drain an operator promotion that is not a lossless switchover while a control plane is configured; and annex 4.2 and 4.5, by decisions 4 and 6 here.
  - ADR-0402 decision 1, by choosing `Continue` for a tied latest designee only when its report is at its designation's epoch or that designation was a `Continue`.
  - ADR-0325 decisions 2 and 10, by letting `StoredPromotionAdministrationV2` (family 78, revision 2) carry designation evidence at a new field 18 in place of the fence at field 8, and the external promotion receipt a version 3 framing that carries it.
supersedes: []
requirements: [REP-005, CPC-028]
packages: [WP-983]
# The planned proof is registered at acceptance as pending requirement CPC-028,
# owned by WP-983 and worded in decision 11, until it lands.
obligations: []
review_triggers:
  - A promotion publishes an epoch other than its designation's, starts from a tail other than the designation's anchor, or runs under a designation that is not the node's own applied latest `Fork`.
  - A designation promotion commits after its vote left the designation's epoch, or a frontier report is served between its vote check and its cutover's commit or failure.
  - Restart or recovery of a cutover-pending or committed designation promotion reads the control store, or a pre-cutover one proceeds without rereading it.
  - A latest `Fork` designee whose report is below its epoch is designated by `Continue`.
  - While a control plane is configured, an operator promotion other than a lossless switchover reaches drain, or a designation promotion uses primary fence evidence, or the reverse.
---
# ADR-0405: A Fork Designee Promotes On Its Committed Designation

## Context

ADR-0387 decision 4 makes every designee other than the latest designation's
primary a `Fork`, which mints a new incarnation through the ADR-0072 stamp
path. SPEC `REP-005` already accepts "a committed designation of the promoted
node at a higher leadership epoch" as fence proof, and requires the receipt to
record every frontier report. Nothing implements it: WP-983's driver appends
and applies a `Fork` and returns, and the only promotion is the operator's
`PromoteFollower`, which needs `PrimaryFenceSourceEvidenceV1` read from the
live old primary, usually dead after a failover. Under a control plane the
operator path checks the designation only after draining the follower, so a
refusal quarantines it. A `Fork` designee that crashes before promoting is, by
ADR-0402's tie rule, designated again by `Continue`, whose epoch step a
follower store cannot write, so the cluster retries without end.

The fence argument is Raft's. A designation at E = base + t is appended by the
leader of term t and committed by a majority. The old primary of epoch e < E
admits or releases only while its vote cell maps to e and its lease holds
(ADR-0387 decision 5); its lease ends before any voter votes for a higher term
(CPC-008), and a release needs acknowledgements from voters whose votes still
map to e (annex 4.1). Once the designation commits, the designee holds every
result released at e (decision 6(d)); whatever the old primary still writes
locally was never quorum-acknowledged, and decision 10 truncates it. The
designation is the fence; no record from the old primary is needed.

## Decision

1. **Evidence.** A promotion selection's evidence is either the existing
   `PrimaryFenceSourceEvidenceV1` or `DesignationFenceEvidenceV1`. The new
   variant holds the cluster id, the designee's node id, the designation epoch
   E, the hold of the promoted follower's registration, every frontier report
   the designation's ranking used (node id and the ADR-0387 report digest
   input), and the designee's retained history at drain, whose tail, lineage
   epoch and incarnation are its anchor. Its reports digest is
   `control_reports_digest_v1` of the reports and its designation digest is
   ADR-0403 decision 2's. Construction and every decode refuse unless the
   catalog is V3, E is above the lineage epoch, the designee's report equals
   the anchor, no report ranks above the anchor by (epoch, sequence), and there
   are at most `MAX_CONTROL_MEMBERS_V1` reports. It cannot express a lossless
   switchover.
2. **Selection.** A designation selection publishes the source incarnation
   plus one at exactly E with application RPO 0 (no reporter holds a commit
   past the anchor). Its request names the source lineage with that hold as
   target, the anchor's sequence as generation, and its own promotion
   operation id as fence operation id, so the attempt cannot pair with an
   operator fence. Item counts and the inheritance fact are ADR-0395 decision
   1's for a promotion that mints an incarnation; the fact's ADR-0326 selection
   commitment uses its own domain and binds the operation id, designation
   digest, designee, hold, source history, applied point, published lineage
   and RPO.
3. **Verification.** The daemon checks the evidence against its local control
   store's applied state before drain, and again after the receiver is closed
   and before `Selected`. The latest applied designation must name this node,
   be a `Fork` at E accepting no loss, have an anchor equal to the drained
   store's tail (sequence, hash, incarnation, lineage epoch) and a reports
   digest equal to the evidence's; the database id in `ClusterInit` must be the
   store's and the cluster id the control store's; and the store must be an
   attached follower. A failure before `CutoverPending` fails the attempt closed
   with the follower intact. Current leadership is not required: the committed
   entry is the fence, and ADR-0387 decision 5 still gates every write.
4. **Frozen frontier.** The second check runs under the annex 4.1 report lock
   and also requires the vote cell to map to E. From that check the node serves
   no frontier report until the cutover commits or fails closed; the lock is
   held only to read the cell and set that state, never across I/O. If a later
   term designates another node, this promotion is an unreleased epoch-E suffix
   that decision 10 truncates.
5. **Flow.** After its `Fork` applies in term t, the designee's driver hands
   the designation and the reports it ranked, held in memory for the term, to
   a new `ControlDesignee::promote`; a node that no longer holds them gives up
   the term. On a follower graph it submits a designation trigger to the
   daemon's exclusive promotion owner. The trigger audits an attempt under the
   fixed service principal `riffdb-control-plane` (actor kind `Service`, a
   capability id minted per attempt) with a new ingress `ControlPlane`, then
   runs the existing phases with decision 3 in place of fence proof and
   capability reauthorization: drain, offline, select, `CutoverPending`, the
   incarnation-stamp cutover at E with its inheritance fact, validation, the
   primary graph, `Succeeded`. The primary graph rebinds the control plane's
   frontier source and epoch stepper. The promotion anchor is the epoch
   boundary at E, so no epoch step is written (ADR-0403 decision 7).
6. **Crash and idempotency.** Before `CutoverPending`, a crash leaves an
   attached follower at the anchor; restart closes any open designation
   attempt as failed and a later term designates it again. At or after
   `CutoverPending`, the daemon completes or reconciles the frozen record
   through the existing receipts before its control plane serves a report,
   checking the record and receipt against themselves and the store (published
   lineage, anchor equal to the applied point, reports digest, decision 1)
   without the control store. A new attempt starts only after every other is
   terminal, so one designation yields at most one Promotion transaction.
7. **Re-designation.** A tied latest designee is designated by `Continue` only
   when its report is at its designation's epoch or that designation was a
   `Continue`. A latest `Fork` designee still below its epoch is designated
   again by `Fork` at its drained head (ADR-0387 decision 9) and promotes under
   the new designation.
8. **Re-attachment (U6, WP-984).** A `Fork` promotion anchor's predecessor is
   the designation's anchor, its inheritance fact names that history, and its
   record carries the cluster id, epoch and reports, so a member can match the
   anchor to a designation in its own applied chain without the old primary.
   How members resume, truncate or rebootstrap stays WP-984's.
9. **Operator promotion.** While a control plane is configured, a
   `PromoteFollower` that is not a lossless switchover is refused before drain
   with `Denied(AuthorizationDenied)` and the remedy `riffdb cluster promote
   --target`. A lossless switchover keeps fence evidence from the live primary
   and needs a `Continue` designation naming its target (ADR-0387 decisions 4
   and 12, WP-984). Without a control plane nothing changes.
10. **Format.** `StoredPromotionAdministrationV2` makes field 8 and a new field
    18, a nested `DesignationFence` (cluster id, designee, hold id, repeated
    reports), one `oneof`; exactly one is present, and field 17 is refused
    beside 18. The audit ingress gains `ControlPlane`. The external promotion
    receipt gains version 3 for a designation selection; versions 1 and 2 are
    unchanged, and a record with 30 reports fits the unchanged 8 KiB caps.
    Fence-variant vectors stay byte-identical; the schema hash, registry,
    schema inventory, durable-format manifest and fixture inventories are
    regenerated for human fixture review, and one revision-2 designation vector
    and one version-3 receipt vector are added. Earlier main-built stores are
    refused by the exact-registry check (ADR-0399).
11. **Requirement.** The acceptance commit adds `CPC-028` to SPEC: "A `Fork`
    designee MUST promote only on its own applied latest `Fork` designation: at
    exactly that designation's epoch, with a new history incarnation, from a
    store whose tail equals the designation's anchor, after checking under the
    report lock that its vote still maps to that epoch, and serving no frontier
    report from that check until the cutover commits or fails closed. Its
    promotion record and receipt MUST carry the cluster id, designee, epoch and
    every frontier report the designation used, and restart and recovery MUST
    revalidate them without the control store. A latest `Fork` designee below
    its epoch MUST be designated again by `Fork`. While a control plane is
    configured, an operator promotion other than a lossless switchover MUST be
    refused before drain."

### Amendment 1: a switchover target promotes on its own `Continue` and keeps the incarnation (accepted 2026-12-04)

WP-984 found on 2026-12-04 that ADR-0387 Amendment 2 item 3 cannot be built
on this record. There, the switchover target X designates itself `Continue`
at `S_handoff` and promotes "by ADR-0353's switchover promotion at the
designated epoch". Decision 9 expected such a switchover to keep fence
evidence from the live primary, but Amendment 2 item 1 has P commit no
`PrimaryFence`: P's recorded hand-off and the committed designation replace
it. With designation evidence, decision 1 cannot express a lossless
switchover, decision 2 always publishes the source incarnation plus one,
decision 3 requires a `Fork`, and decision 10 refuses field 17 beside field
18. ADR-0395 decision 3 requires field 17, the minting-fact reference,
exactly when a promotion keeps the incarnation. The real-daemon proof fails
at the cutover, where the record encoder refuses field 17 beside 18 as
corrupt data.

1. **Evidence.** `DesignationFenceEvidenceV1` is unchanged, with every check
   in decision 1. It may now back a lossless switchover request, built by
   `for_designation` in lossless mode. Nothing else about the request
   changes: it names the source lineage with the designation's hold as
   target, the anchor's sequence as generation, and its own operation id as
   fence operation id.
2. **Selection.** A designation selection whose request is lossless
   publishes the source incarnation at exactly E with application RPO 0. Its
   item counts and its field-17 minting-fact reference are ADR-0395 decision
   3's for a promotion that keeps the incarnation. A minting request still
   publishes the incarnation plus one, and each mode refuses the other's
   published lineage.
3. **Verification.** Decision 3's check also accepts a latest applied
   designation that names this node as a `Continue` at E, accepts no loss,
   and has an anchor equal to the drained tail and a reports digest equal to
   the evidence's. ADR-0387 decision 4 admits that `Continue` for a node
   other than the latest designee only at a head in the latest designation's
   epoch, which is P's `S_handoff`. The vote check, the frozen reports
   (decision 4), the flow (decision 5) and crash handling (decision 6) are
   unchanged. A `Continue` promotes only on a follower graph; a primary's
   own `Continue` still steps (ADR-0403).
4. **Format.** In `StoredPromotionAdministrationV2`, field 17 is permitted
   beside field 18 exactly when the selection keeps the incarnation, and is
   refused beside it otherwise. The external promotion receipt gains version
   4: version 3's layout for a designation selection whose request is
   lossless. Versions 1 to 3 are unchanged. Restart and recovery check field
   17 against the store's audit rows, as ADR-0395 decision 3 does for every
   switchover. A fixtures commit adds one revision-2 record vector carrying
   both fields and one version-4 receipt vector for human review, and
   regenerates the fixture inventory and durable-format manifest.
5. **Requirement.** The acceptance commit appends to SPEC `CPC-028`: "A
   switchover target MUST promote only on its own applied latest `Continue`
   designation, at exactly that designation's epoch, keeping the history
   incarnation, from a store whose tail equals the designation's anchor,
   with the same vote check, frozen reports and recorded reports as a `Fork`
   designee."
6. **Design tests.** Interface safety: no operator surface changes; only
   `cluster switchover` leads to this promotion, and it names a voter alone.
   It cannot lose a write: the anchor is `S_handoff`, which the target held
   before P recorded the hand-off, and the published lineage is P's own at a
   higher epoch. Scale: one more receipt version and no new reads.
7. **Checks.** Storage: a lossless designation selection publishes the
   source incarnation at E and refuses the successor lineage, and a minting
   one refuses the source incarnation. A record with fields 17 and 18 round
   trips only when the incarnation is kept, and the version-4 receipt round
   trips. Real daemons: ADR-0387 Amendment 2 item 10's first proof, in which
   the target keeps the incarnation and every released write.

Review trigger: a designation promotion keeps the incarnation without being
its node's own applied latest `Continue` at an anchor in the previous
designation's epoch, or mints one under a `Continue`.

## Options considered

1. **Synthesize a primary fence from quorum evidence**, as the removed quorum
   certificate did: a record the old primary never wrote. Rejected.
2. **Collect fresh voter certificates at promotion:** repeats the Raft vote.
   Rejected.
3. **Store the reports in every `DesignatePrimary` entry:** every control entry
   grows for data only the designee needs. Rejected.
4. **Revalidate against the control store at recovery:** later designations
   and purges change it, and a frozen record must not be reinterpreted.
   Rejected.
5. **The committed designation as evidence, frozen at `CutoverPending`:**
   chosen; Raft's term fence.

## Consequences

- Automatic failover completes: two surviving voters designate, and the
  designee promotes and admits writes with no operator and no old primary.
- One evidence variant, one oneof field, one ingress value, one receipt
  version and one commitment domain; no new family, attribution or Raft entry.
- A designee crash before `CutoverPending` costs a term and a re-designation.

## Standing design tests

- **Interface safety:** no operator surface names an epoch, term or
  designation, or promotes around one, while a control plane runs.
- **Scale:** at most `MAX_CONTROL_MEMBERS_V1` reports per record within 8 KiB;
  two control-store reads per promotion.

## Checks

- Storage: evidence and selection refuse a wrong anchor, epoch, designee
  report, outranking report, lossless mode, fence operation id or RPO; the
  revision-2 record and version-3 receipt round trip and refuse both or
  neither variant and field 17; the widest record fits; restart, recovery and
  cold validation pass with no control store present.
- Model (CPC-004): primary death, a designee killed at each phase, a vote
  granted during promotion; one writer per epoch, published epoch exactly E,
  no quorum-acknowledged commit lost, re-`Fork` never `Continue`, no report
  between the check and the commit.
- Real daemons, three voters under quorum and automatic failover: the primary
  is killed after a quorum-acknowledged write, the survivors designate by
  `Fork`, and the designee promotes and admits a write at E with a new
  incarnation that reads the earlier one; its receipt holds both reports and
  RPO 0; `PromoteFollower` on the other survivor is refused with that follower
  intact; killing the designee at each phase leaves exactly one Promotion
  transaction and a valid store.
