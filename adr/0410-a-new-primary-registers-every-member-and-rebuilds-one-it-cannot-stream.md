---
adr: "0410"
title: A New Primary Registers Every Member And Rebuilds One It Cannot Stream
status: accepted
tier: guarantee
date: 2026-11-29
accepted: 2026-11-30
acceptance: 'maintainer, in session, 2026-11-30: exact text, with its annex text, accepted as it stands at 0281d6d80; Amendment 1 accepted in session, 2026-11-30, exact text as it stands at f5dd582c8; Amendment 2 accepted in session, 2026-11-30, exact text as it stands at c4c8ed9af'
requires: [ADR-0387, ADR-0326, ADR-0403, ADR-0405, ADR-0408]
amends:
  - ADR-0387 decision 8, by meeting its registration rule with fresh audited registrations at the new primary's lineage; decision 10, by replacing premise U6 with decisions 1 to 3 here; decision 11 and annex 4.5, by admitting decision 3's rebuild beside truncation; and annex 4.6 and section 6, by the annex text decision 5 names.
  - SPEC CPC-011, CPC-012 and CPC-018, and new CPC-029 (decision 5).
supersedes: []
requirements: [CPC-011, CPC-012, CPC-018, CPC-029]
packages: [WP-984]
# The planned proof is registered at acceptance as pending requirement CPC-029,
# owned by WP-984 and worded in decision 5, until it lands.
obligations: []
review_triggers:
  - A member's store is replaced, wiped or rewound while it holds a frame past its fork point, other than by decision 10's truncation after its receipt.
  - A rebuild swaps in a sibling store that has not validated, or while the node's vote maps above the source's epoch, or a node serves a read or sends an acknowledgement while its rebuild intent exists.
  - A node crosses a `Fork` anchor in place from any point other than exactly the predecessor tail its inheritance fact names.
  - A new primary admits an application write before registering every member and learner, or registers one other than through the audited registration operation with its hold at the anchor.
  - Position on the designee's lineage is decided other than from points and retained inheritance facts, or a second writer can write within one history incarnation.
  - A rebuild bypasses the bootstrap transfer limits, or a node runs two at once.
---
# ADR-0410: A New Primary Registers Every Member And Rebuilds One It Cannot Stream

## Context

WP-984's probes (f4115ebc2), reproduced independently, falsify two ADR-0387
premises. U5: registrations (`replication_source_holds/v1`) and history
(`changelog_history/v3`) are source-only, followers hold neither, and every
promotion cutover drops both and keeps only its anchor, so a new primary holds
no registration and annex 4.6's "the new primary's replicated rows govern"
names nothing. U6: a `Fork` anchor starts its incarnation at sequence 1 with no
predecessor, cursor and follower apply refuse another incarnation, and a
switchover target's history also starts at its anchor. No node can send a
member the frames it lacks below an anchor: followers keep no history, and a
deposed primary's frames are below every member's vote (annex 4.1). Only the
anchor's inheritance fact (ADR-0326 decision 11) names the predecessor tail.
So decision 10 and CPC-011 require a re-attachment that decision 11, annex 4.5
and CPC-018 forbid. U9 is false too (a V3 receipt carries only the prior
value's hash), which selects the sibling store decision 10 already names.

## Decision

1. **Position.** Every writer of a history incarnation starts it at its
   anchor, is its previous writer, or continues at that writer's head after it
   closed admission (decision 4), so two stores of one incarnation differ only
   in length. A store's exit from incarnation J is its tail if J is its own,
   else the predecessor tail its inheritance fact for J's successor names. For
   the latest J on both lineages, a node's fork point is the lower of its exit
   and the designee's; equal sequences with different hashes, or an exit no
   retained fact names, fail closed as `history_diverged`. The node is a
   prefix when its fork point is its tail; otherwise decision 10's truncation
   (annex 4.6, 4.8) or refusal applies, unchanged.
2. **Re-attachment.** A prefix member or learner at or above the designee's
   minimum resume point resumes. One exactly at an anchor's predecessor tail
   crosses it in place: a switchover anchor as today; a `Fork` anchor, sent
   first, is applied in one durable transaction installing the new lineage
   after the node checks that its inheritance fact names exactly its applied
   point. Any other prefix is rebuilt.
3. **Rebuild** (Raft's InstallSnapshot), with no operator step under either
   acknowledgement mode, since a prefix discards nothing: decision 10's
   sibling-store path with an empty discarded range and an intent naming the
   designation's epoch, lineage and the node's tail instead of a receipt. The
   node bootstraps from the primary under its registration and the existing
   transfer limits, and swaps the validated store in under the 4.1 report lock
   only while its vote maps to the source's epoch, else discards it and
   re-attaches to the newer designee. Until it re-attaches it serves no read,
   sends no acknowledgement and reports its old store. A node runs one rebuild
   at a time; a source over its limits returns a typed retry; `cluster status`
   shows it.
4. **Registrations.** Before admitting an application write, a new primary
   registers each member's and learner's membership hold (decision 3) at its
   own lineage, with the hold at the anchor, through the audited
   `RegisterFollower` operation under ADR-0405's `riffdb-control-plane`
   principal and `ControlPlane` ingress, idempotent by hold id. A former
   primary's registrations are source-only and go with its store.
5. **Text.** The acceptance commit changes SPEC: in `CPC-011`, "MUST re-attach
   without operator action;" becomes "MUST re-attach without operator action,
   by resuming, by crossing the designee's anchor in place from its
   predecessor tail, or by a rebuild from the designee under `CPC-029`;"; in
   `CPC-012`, "MUST hold a registration for every member and learner" becomes
   "MUST register every member and learner at its own lineage, with the hold
   at its anchor, through the audited registration operation"; in `CPC-018`,
   "except by suffix truncation" becomes "except by suffix truncation or a
   rebuild from the designee under `CPC-029`"; and it adds after `CPC-028`:
   "`CPC-029`: A member or learner whose history is a prefix of the designee's
   lineage below the designee's minimum resume point, other than at an
   anchor's predecessor tail, MUST be rebuilt from the designee without
   operator action into a sibling store under its registration and the
   bootstrap transfer limits, swapped in only after it validates and while its
   vote maps to the source's epoch, one rebuild per node at a time, serving no
   read and sending no acknowledgement until re-attached, and completing or
   resuming after a kill at any step with the old store intact until the swap;
   a node holding a frame past its fork point MUST NOT be rebuilt except by
   suffix truncation after its receipt." The annex changes as its separate
   commit states; ADR-0387's body is unchanged.

### Amendment 1: a control-plane registration is authorized by the designation, not a capability (accepted 2026-11-30)

Decision 4 registers members through `RegisterFollower` under the
`riffdb-control-plane` principal. That operation is authorized twice against
the caller's stored capability: by policy when the request is admitted, and
again inside the commit coordinator (`replication_administration.rs:99-141`).
The service principal holds no stored capability, and must not: a stored
capability is a grant that can be minted, exported or claimed. ADR-0405's own
promotion path does not use a capability either. It builds the principal
inside the server and is fenced by the committed designation (decision 5
there). This amendment gives registration the same shape, as etcd and Raft
implementations do for internal membership bookkeeping, which never passes
through client authorization.

1. **A separate commit intent.** The new primary commits each registration as
   a control-plane registration intent of the commit coordinator. It is not a
   `RegisterFollower` request: no policy or capability check runs, and no
   request path, configuration value, CLI command or public RPC can construct
   it. Only the server's control-plane host builds it, as it builds the
   ADR-0405 promotion.
2. **Authorized by consensus state.** The coordinator commits the intent only
   when all of these hold, all read under the report lock in the same
   transaction: the node's latest applied designation names this node at the
   store's current epoch; the node's vote maps to that epoch; and the hold
   being registered belongs to a member or learner the applied membership
   records. Anything else is refused as `control_registration_refused`, and
   nothing is written.
3. **The same record and audit.** It writes the same registration row and hold
   as `RegisterFollower`, with the hold at the anchor. It writes one audit
   record with actor kind `Service`, principal `riffdb-control-plane`, ingress
   `ControlPlane` and the designation's epoch. It is idempotent by hold id.
   Operator `RegisterFollower` and its authorization are unchanged.
4. **Proof.** These tests run against real daemons:
   - after a failover, every member has exactly one audited control-plane
     registration before the first application write;
   - a repeated registration writes nothing;
   - after the vote moves above the designation's epoch, a registration is
     refused, and so is one for a hold the membership does not record.
   A compile-fail or architecture test shows the intent is unreachable from
   `riffdb-service`'s request handlers and from configuration.

### Amendment 2: a registration at the anchor is not an acknowledgement (accepted 2026-11-30)

WP-984 found that the source progress computation
(`changelog_v3_progress.rs`) counts every live hold's position as that
follower's acknowledgement. A hold registered at the anchor under decision 4
therefore counts each member as holding everything through the anchor. A
`Fork` designee's anchor is its own tail, which can include commits no other
member holds: ADR-0408 guarantees only that it holds every released commit.
Retrying such a commit on the new primary releases it on a count of members
that never received it, and losing the designee before they catch up loses an
answered commit. Raft resets every follower's `matchIndex` on election and
counts only replies received in the new term.

1. **Retention, not acknowledgement.** A control-plane registration places its
   hold at the anchor so retention keeps every frame the member may need. Until
   that member acknowledges a position under the primary's epoch, through its
   stream (ADR-0413) or an acknowledging open, the hold counts toward no
   release, no barrier target and no prepared or applied cutover count.
2. **What counts.** A release, the voter-removal barrier and Held(C) count a
   member only at a position it acknowledged under the primary's epoch. The
   primary counts itself as ADR-0408 decision 4 states.
3. **Effect.** A retry after failover of a commit the deposed primary released
   is released once K members of each configuration acknowledge it under the
   new epoch, which they do as soon as they stream; until then it answers as
   any unreleased commit does. A commit only the designee holds is never
   released by registration.
4. **Proof.** WP-984: on real daemons, after a `Fork` designation whose anchor
   is beyond every other member, a retried command at the anchor is not
   released until K members acknowledge it under the new epoch, and is
   released once they do; the failover tests' retried commands are released
   only after those acknowledgements.

## Options considered

1. **Rebuild every member, even one at the predecessor tail:** simpler, but a
   three-voter quorum cluster with a voter dead would release no write after a
   quiet failover until a full bootstrap ended. Rejected.
2. **Stream from the deposed primary:** usually dead, possibly diverged, below
   every member's vote. Rejected.
3. **Followers keep a bounded window of received history:** cheapest catch-up,
   but history stops being source-only and every follower apply writes more;
   a separate record if decision 3's cost bites.

## Standing design tests

- **Interface safety:** no application surface changes; no command requests or
  skips a rebuild, it discards nothing, and `follower rebootstrap` stays the
  only path that records accepted loss.
- **Scale:** one bounded bootstrap per node at a time under existing limits; a
  member strictly behind an anchor pays a full bootstrap, and under quorum
  with a voter dead releases wait for it.

## Checks

Real daemons, three voters and a learner, quorum and `auto_failover`, each RED
on the unpatched build first: after the primary dies a learner held behind is
rebuilt and reads every quorum-acknowledged commit, a voter at the predecessor
tail crosses with no bootstrap, every member has an audited registration
before the first write, and a local-acknowledgement suffix is refused with
data intact. A kill after each rebuild step (intent, transfer, validation,
rename, directory fsync, old-store removal, intent removal) recovers serving
nothing before re-attachment; a vote moved before the swap discards the
sibling. The explored model checks one chain per incarnation and that no
rebuild removes a quorum-acknowledged commit.
