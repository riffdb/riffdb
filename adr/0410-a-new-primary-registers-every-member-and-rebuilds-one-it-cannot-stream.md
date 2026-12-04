---
adr: "0410"
title: A New Primary Registers Every Member And Rebuilds One It Cannot Stream
status: accepted
tier: guarantee
date: 2026-11-29
accepted: 2026-11-30
acceptance: 'maintainer, in session, 2026-11-30: exact text, with its annex text, accepted as it stands at 0281d6d80; Amendment 1 accepted in session, 2026-11-30, exact text as it stands at f5dd582c8; Amendment 2 accepted in session, 2026-11-30, exact text as it stands at c4c8ed9af; Amendment 3 accepted in session, 2026-12-02, exact text as it stands at 8e67050c6; Amendment 4 accepted in session, 2026-12-02, exact text as it stands at 8c420c50a; Amendment 5 accepted in session, 2026-12-02, exact text as it stands at b7a328a95; Amendment 5 item 9 accepted in session, 2026-12-02, exact text as it stands at 9bd0e0067; Amendment 6 accepted in session, 2026-12-02, exact text as it stands at ed060ec15; Amendment 7 accepted in session, 2026-12-03, exact text as it stands at 5026fa0f5; Amendment 8 accepted in session, 2026-12-03, exact text as it stands at ef2f408f4 on the WP-984 branch; Amendment 9 accepted in session, 2026-12-03, exact text as it stands at 958234a9d; Amendment 10 accepted in session, 2026-12-03, exact text as it stands at 4b14cce58; Amendment 11 accepted in session, 2026-12-03, exact text as it stands at 1ada58ba4; Amendment 12 accepted in session, 2026-12-04, exact text as it stands at bdbd2ff19; Amendment 13 accepted in session, 2026-12-04, exact text as it stands at 87dc3a2ba'
requires: [ADR-0387, ADR-0326, ADR-0403, ADR-0405, ADR-0408]
amends:
  - ADR-0387 decision 8, by meeting its registration rule with fresh audited registrations at the new primary's lineage; decision 10, by replacing premise U6 with decisions 1 to 3 here; decision 11 and annex 4.5, by admitting decision 3's rebuild beside truncation; and annex 4.6 and section 6, by the annex text decision 5 names.
  - SPEC CPC-011, CPC-012 and CPC-018, and new CPC-029 (decision 5).
  - SPEC CPC-029, and the replication refusal enum by `REPLICATION_REFUSAL_BOOTSTRAP_NOT_PERMITTED` (Amendment 3 decisions 6 and 8).
  - ADR-0414 Amendment 1 decision 2, Amendment 2 decision 3 and Amendment 3 decision 2, and SPEC CPC-029 (Amendment 4 decisions 4, 6 and 8).
  - SPEC CPC-029, and the replication refusal enum by `REPLICATION_REFUSAL_BEHIND_FORK_ANCHOR` (Amendment 5 decisions 2 and 6, accepted 2026-12-02).
  - SPEC CPC-029, the replication stream response by `sender_lineage` (field 10) and the replication protocol revision to 3 (Amendment 6 decisions 1, 2 and 8, proposed).
  - ADR-0414 Amendment 3 decision 1, decision 6 and Amendment 4 decisions 4 and 10 here, SPEC CPC-030, and the replication stream response by `designee_node_id` (field 11) within protocol revision 3 (Amendment 7 decisions 1 to 6, proposed).
  - SPEC CPC-019 and CPC-029, ADR-0387 annex 4.6 step (2), Amendment 5 decision 2 for an open past the predecessor tail, the replication refusal enum by `REPLICATION_REFUSAL_TRUNCATE_SUFFIX` and `REPLICATION_REFUSAL_HISTORY_DIVERGED`, the replication administration record by `ACTION_DISCARD_SUFFIX` and `ACTION_PERMIT_ACCEPTED_LOSS`, SPEC CPC-011, and `ChangeClusterRequest` by `rebootstrap_member` (Amendment 8 decisions 1 to 10, proposed).
  - SPEC CPC-011, ADR-0353 decision 3 by a demotion conversion across a `Fork` anchor, and decision 3 and Amendment 8 decision 5 here by admitting a primary store as the store a rebuild replaces (Amendment 9 decisions 1 to 7, proposed).
  - SPEC CPC-011 and CPC-019, annex 4.6 step (4), Amendment 9 decisions 2 and 3, and Amendment 8 decision 5 by a conversion in place over a suffix of source-only frames after its receipt (Amendment 10 decisions 1 to 6, proposed).
  - Amendment 8 decisions 10.1, 10.2 and 10.8 and ADR-0387 Amendment 4 item 2, by keeping a permission across its primary's `Continue` epoch step and a follower's `FOLLOWER_MODE` answer (Amendment 12 decisions 1 and 2, proposed).
supersedes: []
requirements: [CPC-011, CPC-012, CPC-018, CPC-029]
packages: [WP-984]
# The planned proof is registered at acceptance as pending requirement CPC-029,
# owned by WP-984 and worded in decision 5, until it lands.
# Amendment 5's proofs, listed in its decision 8, become obligations once they
# exist: a_member_behind_minimum_resume_bootstraps_under_its_anchor_registration,
# a_member_at_the_tail_crosses_in_place_after_a_slow_promotion and
# a_foreign_lineage_is_refused_and_neither_crossed_nor_rebuilt.
# Amendment 6's proofs, listed in its decision 10, become obligations once they
# exist: a_bootstrap_resumed_across_an_epoch_step_completes,
# a_bootstrap_from_a_sender_the_vote_does_not_admit_writes_nothing and
# a_sender_statement_the_artifact_does_not_continue_into_is_refused.
# Amendment 7's proofs, listed in its decision 8, become obligations once they
# exist: an_empty_joiner_whose_named_designee_is_restarting_joins_after_it_returns,
# a_join_file_lacking_the_designee_is_refused_on_agreeing_hints and
# an_empty_joiner_retries_a_round_whose_designee_hints_disagree.
# Amendment 8's proofs, listed in its decision 9, become obligations once they
# exist: a_deposed_primary_truncates_its_quorum_suffix_after_a_durable_receipt,
# a_truncation_killed_at_each_step_resumes_inside_its_receipt and
# a_local_acknowledgement_suffix_is_refused_as_history_diverged, and its
# decision 10's a_diverged_member_rejoins_by_rebootstrap_with_an_accepted_loss_receipt,
# a_rebootstrap_permission_survives_a_primary_kill_and_is_consumed_once and
# follower_rebootstrap_is_refused_for_application_roles_and_served_only_by_the_leader.
# Amendment 9's proofs, listed in its decision 9, become obligations once they
# exist: a_deposed_primary_at_the_fork_point_crosses_in_place_without_a_bootstrap,
# a_deposed_primary_behind_the_fork_point_is_rebuilt,
# a_deposed_primary_past_the_fork_point_truncates_under_its_receipt,
# a_deposed_primary_conversion_killed_at_each_step_lands_on_one_store and
# a_replaced_dead_voter_lets_the_cluster_survive_a_second_primary_loss.
# Amendment 10's proofs, listed in its decision 8, become obligations once they
# exist: a_deposed_primary_past_the_fork_point_by_source_only_frames_converts_in_place,
# a_source_only_suffix_conversion_killed_at_each_step_lands_on_one_store and
# a_deposed_primary_store_converts_over_a_source_only_suffix.
# Amendment 13's proof is declared below.
obligations:
  - id: permission-lapses-at-switchover
    package: WP-984
    proof: a_permission_lapses_at_a_switchover_and_its_replay_re_permits_on_the_target
    says: Amendment 13. An accepted-loss permission lapses at a switchover, and a replay of its request_id on the target commits the permission there rather than answering done for one the target does not hold.
review_triggers:
  - A member's store is replaced, wiped or rewound while it holds a frame past its fork point, other than by decision 10's truncation after its receipt.
  - A rebuild swaps in a sibling store that has not validated, or while the node's vote maps above the source's epoch, or a node serves a read or sends an acknowledgement while its rebuild intent exists.
  - A node crosses a `Fork` anchor in place from any point other than exactly the predecessor tail its inheritance fact names, or, under Amendment 10, a deposed primary's receipt range of source-only frames above it.
  - A new primary admits an application write before registering every member and learner, or registers one other than through the audited registration operation with its hold at the anchor.
  - Position on the designee's lineage is decided other than from points and retained inheritance facts, or a second writer can write within one history incarnation.
  - A rebuild bypasses the bootstrap transfer limits, or a node runs two at once.
  - Under Amendment 3, a registration that acknowledged a point past the anchor is bootstrapped again, one awaiting bootstrap counts toward a release, barrier, cutover or catch-up check, or a hold id holds two bootstrap holds or both stream and bootstrap custody.
  - Under Amendment 4, a bootstrap is admitted for a request lineage other than the source's current lineage or the one predecessor its minting fact names, or an artifact is cut on any lineage but the source's current one; or an empty node opens to anything but the members its join file records, or is admitted by one that is not the applied designee.
  - Under Amendment 5, a designee answers `BEHIND_FORK_ANCHOR` or `FOREIGN_LINEAGE` before it is ready, a member rebuilds on any other answer or swaps in a store its own tail is not a prefix of, or `FOREIGN_LINEAGE` starts a crossing or a rebuild.
  - Under Amendment 6, a receiver judges a bootstrap artifact by its own epoch instead of the stated sender lineage, accepts a sender its vote does not admit or an artifact that does not continue into the stated lineage, persists a statement, or discards a sibling on any answer but the one decision 6 names.
  - Under Amendment 7, a member names a designee without passing the known-leader rule or on a stream not bound to a member, the hint is taken from a request, persisted or carries an endpoint, or a joiner refuses start on a round whose hints name a member its file records or disagree.
  - Under Amendment 9, a deposed primary writes to its store before the designee answers, admits a write or releases a result, converts in place from any point other than exactly the predecessor tail or Amendment 10's receipt range, or discards its primary store before a sibling validates.
  - Under Amendment 10, a deposed primary writes a history frame before it re-attaches, converts in place over a range holding a frame that carries a mutation, or converts without its receipt and an intent naming it.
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

### Amendment 3: a registration still at the anchor may bootstrap (accepted 2026-12-02)

WP-984 found that decision 3 cannot run. At a `Fork` designation the first
registration round places every member and learner at the anchor
(`control_plane_host/registrations.rs:209`), and that placement registers the
hold `Attached` (`replication_administration_write.rs:138-146`). A bootstrap
hold is admitted only for a registration `AwaitingBootstrap`
(`changelog_registered_ack.rs:72-80`, checked at
`store_changelog_source_control.rs:555-575`, in custody and at attachment). So
a node with no store, or with a prefix below the designee's minimum resume,
is refused `invalid_position`, which its start does not retry
(`daemon_follower.rs:219`). That includes a learner whose first bootstrap had
not finished when the primary died. The designee cannot place it correctly at
registration, because it learns nothing about a member's store until the
member connects. Raft's leader sends `InstallSnapshot` when a follower's next
entry is no longer in its log. It decides from the follower's position, not
from how the follower was added.

1. **When.** The source admits a bootstrap hold for an `Attached`
   registration when, at the hold's commit, the registration has
   acknowledged nothing past the history's anchor. Its persisted hold is
   at the anchor and, under ADR-0413 Amendment 1, its in-memory point is
   absent or at the anchor. This is the fact `changelog_v3_progress.rs:43-56`
   already uses for not counting it. The source decides from its own state.
   The bootstrap request gains no field, and the source trusts no report of
   the member's store. An empty store is the empty prefix. A store whose tail
   is below the anchor, or on a predecessor incarnation it cannot cross in
   place (decision 2), is a prefix below minimum resume. All of these are
   decision 3's case. The two other triggers named for this gap reduce to
   this rule. A hold at the anchor is never below minimum resume, because
   registration requires the anchor to be resumable and retention never
   passes a live hold (`REP-006`). A follower with an empty store or a short
   prefix has acknowledged nothing past the anchor.
2. **Not after progress.** A registration that has acknowledged a point past
   the anchor is never bootstrapped again. Raft resends a snapshot in that
   case because its log compaction ignores followers. Here, as with a
   PostgreSQL replication slot, retention keeps everything at or above a live
   hold. A member that still has its store can therefore always resume. One
   that cannot has lost, replaced or rewound its store, which `CPC-018`
   forbids. Its earlier acknowledgements may have released commits, so an
   automatic re-bootstrap would hide a durability fault. etcd likewise
   requires a member whose data directory is lost to be removed and added
   again. Such a member's bootstrap is refused under decision 6. The operator
   removes it and adds it again, and it gets a new hold.
3. **The registration returns to awaiting bootstrap.** The transaction that
   writes the bootstrap hold also rewrites the registration as
   `AwaitingBootstrap`. It keeps the hold, `registered_at`, budget, expiry and
   degradation point, and it adds no receipt beyond the hold write's own.
   From then on the existing pending-registration rules apply unchanged:
   custody (`changelog_bootstrap_custody.rs:31-39`), attachment at the
   bootstrap fence or a later point (`attach_bootstrap_at`, ADR-0403
   decision 6), and resumable transfer. No new phase, row or record is added.
   A delta-switchover attach (`permits_delta_switchover_attach`) stays as it
   is. It never applies under a `Fork` anchor at sequence 1.
4. **Hold and counting.** While the registration bootstraps, its hold stays at
   the anchor and the bootstrap hold keeps history from its cut. Attachment
   removes the bootstrap hold and moves the registration's hold to the
   attachment point in one transaction, as today. The source drops any
   in-memory point for the hold at the rewrite. An `AwaitingBootstrap`
   registration counts toward no release, no voter-removal barrier, no
   prepared or applied cutover count and no learner catch-up check
   (`changelog_v3_progress.rs:48-53`, Amendment 2, ADR-0413 Amendment 1
   decision 1). It counts again only from an acknowledgement under the
   primary's current epoch after it attaches: the attachment's own, or any
   later one.
5. **Fencing.**
   - **Current lineage.** The rewrite and the bootstrap hold commit in one
     transaction at the source's drained barrier. They are refused when the
     store is write-fenced, in follower mode, or retired from source
     admission. The bootstrap hold is cut on the store's current lineage, and
     the registration's lineage must continue into it.
   - **No double custody.** A hold id has at most one bootstrap hold. A
     second begin at another fence is refused, and a resume reuses the first.
     The registration is in exactly one phase, so the stream path and the
     bootstrap path never both hold custody. A stream open on the hold at the
     rewrite is closed. Its acknowledgements are refused as they are for any
     registration that is not attached. The receiver still runs one rebuild
     at a time (decision 3).
   - **A concurrent epoch step.** The registration and custody continue
     across the step (ADR-0403 decision 6). The receiver attaches at the
     fence or at the later point its vote tailed to.
   - **A concurrent `Fork`.** Registrations and bootstrap holds are
     source-only and go with the deposed store (decision 4). That store is
     write-fenced, so it can attach nothing, and custody refuses an artifact
     whose lineage does not continue into the current one. The receiver
     discards a sibling whose source epoch its vote no longer maps to
     (decision 3). It then bootstraps under the new designee's anchor
     registration, by decision 1 again.
   - **Retention and cutover.** The rewrite is written by the transaction
     that writes the bootstrap hold, so the freeze and write-fence rules that
     govern that hold today govern it too.
6. **Refusals.** A bootstrap for an `Attached` registration that fails
   decision 1 is refused with the new typed replication refusal
   `REPLICATION_REFUSAL_BOOTSTRAP_NOT_PERMITTED = 13`
   (`bootstrap_not_permitted`). The follower does not retry it. It writes
   `RDB-LOG-0309` at once with `retry=false` and reason
   `bootstrap_not_permitted`, with fix
   `remove_this_member_and_add_it_again_its_store_was_lost_or_replaced`, and
   its start ends. The other cases keep their existing refusals: no
   registration is `not_member` (`CPC-024`), a retired registration is
   `invalid_position`, and a source over its transfer limits returns
   decision 3's typed retry.
7. **Crash.** The rewrite commits with the bootstrap hold or not at all.
   Before the commit the registration stays attached at the anchor and the
   retry repeats decision 1. After it, a restarted source finds the
   registration `AwaitingBootstrap` beside its bootstrap hold, counts
   nothing for it, and the receiver resumes the transfer from its durable
   page. Attachment's crash edges, and its idempotent retry
   (`attached_between`), are unchanged.
8. **Text.** The acceptance commit appends to SPEC `CPC-029`: "A
   registration whose hold has acknowledged nothing past the designee's
   anchor MUST be returned to awaiting bootstrap in the transaction that
   writes its bootstrap hold, and MUST count toward no release, barrier,
   cutover or catch-up check until it attaches again; a registration that
   acknowledged a point past the anchor MUST NOT be bootstrapped again, and
   its bootstrap MUST be refused as `bootstrap_not_permitted`."
9. **Design tests.** Interface safety: the only change to the application,
   CLI, MCP or SDK surface is one output-only refusal on the member
   replication protocol. No caller, follower or operator setting chooses
   whether a registration returns to awaiting bootstrap, chooses its fence,
   has a bootstrapping registration counted, or uses a bootstrap to discard
   acknowledged progress. Scale: one extra row rewrite in the transaction
   that writes the bootstrap hold, a check over at most 16 holds, one
   bootstrap hold per hold id and one rebuild per node.
10. **Package and checks.** WP-984 implements this amendment. Decision 3's
    rebuild and `CPC-029` are already in its scope, and the rebuild cannot
    run without it. Its allowed paths cover the storage, server, service,
    protocol and client crates this touches. The proofs are real-daemon
    tests in `tests/replication_control_plane/`, each RED on the unpatched
    build first and tagged `CPC-029` (`CPC-011` where noted):
    - `a_fork_with_an_empty_learner_bootstraps_it_and_then_counts_it`: a
      learner whose directory is still empty when the primary dies is
      registered at the `Fork` anchor. It bootstraps from the designee and
      serves no read until it attaches. Until it attaches, `cluster member
      promote` is refused as `cluster_learner_behind`. After it attaches and
      acknowledges it is admitted, and the learner reads every
      quorum-acknowledged commit (`CPC-011`).
    - `a_member_behind_minimum_resume_bootstraps_under_its_anchor_registration`:
      a voter stopped behind its peers is a prefix below the designee's
      minimum resume after a `Fork`. It is rebuilt under its anchor
      registration. With the third voter stopped, a write is not released
      before the rebuilt voter attaches and is released once it acknowledges.
    - `a_follower_with_progress_is_never_bootstrapped_again`: an attached
      follower that has acknowledged past the anchor resumes after a restart
      and writes no bootstrap hold. With its store moved aside, its
      bootstrap is refused `bootstrap_not_permitted` and it logs
      `RDB-LOG-0309` with `retry=false`. Its registration bytes and the
      retained history are unchanged.
    - `a_bootstrap_from_an_anchor_registration_completes_after_a_kill_at_each_step`:
      the test kills the source after the rewrite commits, the receiver
      mid-transfer and after publication, and the source at each attachment
      crash edge. After every restart the hold id has one registration in one
      phase and at most one bootstrap hold, nothing counts it before
      attachment, and the bootstrap completes. A `Fork` during the transfer
      makes the receiver discard the sibling and bootstrap from the new
      designee. An epoch step during it ends in attachment at the later
      point.

### Amendment 4: a bootstrap may name the history the source forked from (accepted 2026-12-02)

WP-984 found, implementing Amendment 3 at 9b01da303, that a node with no
database store cannot name the history a `Fork` starts. The `Fork` mints its
incarnation through reservations. The control store records only the
designee's head on the predecessor (`ControlDesignationAnchorV1`), so a
lineage is derived only from a `Continue` designation
(`control_plane_host.rs:1153-1160`). An empty joiner names its join file's
incarnation (ADR-0414 Amendment 2), the predecessor after a `Fork`. The
source opens the bootstrap's cursor at the request lineage and refuses
another incarnation as `FOREIGN_LINEAGE` (`replication_source_bootstrap.rs:91`,
`changelog_v3/stream.rs:362`). The receiver refuses a manifest its lineage
does not continue into (`replication_follower_receiver.rs:75-78`). The joiner
reports `JoinFileStale` (`daemon_follower.rs:241-254`). `continues_into`
(`history.rs:87`) admits epoch steps within one incarnation only, so it
cannot admit a predecessor by itself. The same refusal blocks Amendment 3
decision 1's store on a predecessor incarnation. In Raft, `InstallSnapshot`
carries the leader's state whatever the follower holds. The request lineage
only has to rule out another database or history.

1. **What a request may name.** The source admits a bootstrap request whose
   lineage L has its database id and catalog, and either continues into its
   current lineage (ADR-0403 decision 6), or continues into the predecessor
   lineage named by the inheritance fact that minted its current incarnation
   (ADR-0326 decision 11). That fact is read from the source's own state at
   its history anchor (`read_minting_fact`), one audit row. The bound is one
   `Fork`: the fact names one predecessor, and the source walks no further.
   The same check applies at begin and at resume. Tail and follower opens are
   unchanged: there a predecessor is only decision 2's crossing.
2. **The artifact is the source's current lineage.** The bootstrap hold,
   manifest and fence are cut on the source's current lineage, as today
   (Amendment 3 decision 5). The request lineage selects no fence, position
   or hold. The receiver adopts the manifest fence's lineage (ADR-0414
   Amendment 2 decision 2). Before it publishes the store it checks decision
   1 itself: its request lineage continues into the manifest's, or the
   validated store's minting fact at the manifest's anchor names its
   request's database and incarnation, and its lineage continues into that
   fact's predecessor. Otherwise it fails closed. A receiver that holds a
   store swaps only a prefix of that predecessor tail (decisions 1 and 3).
3. **What an empty node names.** It names its applied designation's anchor
   incarnation when its control store holds one. For a `Fork` this is the
   predecessor, which decision 1 admits. Otherwise it names its join file's,
   at epoch 1, as today. No field, RPC or setting is added.
4. **Finding the designee.** Before its first bootstrap an empty node cannot
   apply the new designation: its control endpoint is installed only when a
   database graph attaches (`control_plane_host.rs:1553-1565`), and control
   RPCs are authorized against a capability store it lacks (`:1908`).
   A join file that names a dead former designee would therefore leave it
   retrying forever. Like an etcd or Raft client with an endpoint list, it
   tries the members it already has. The join file lists every member's
   endpoint and TLS identity in node id order (`ClusterJoinFileV1.members`,
   `riffdb-types/src/cluster_join.rs:23-42`; `control_plane_host/join.rs:50-66`).
   - **Order.** A round opens first to the designee the file names, then to
     every other member except itself, in node id order. Each open verifies
     that member's leaf for its recorded TLS identity, as it does for the
     designee today. A round makes at most `MAX_CONTROL_MEMBERS_V1 - 1`
     opens. Rounds repeat until one is admitted or the process stops, with
     the existing open backoff between them: 100 ms doubling to 2 s
     (`daemon_follower.rs:15-16`).
   - **Who admits.** Only the applied designee serves a member bootstrap.
     Every other member answers `NOT_DESIGNEE` (ADR-0414 Amendment 3), or
     `UNAVAILABLE` if it has no designation yet. Either answer moves the
     node to the next member. The source binds the stream to the hold its
     applied membership records (ADR-0393 decision 8), so finding a member
     grants nothing.
   - **Giving up.** A round where every other member answers `NOT_DESIGNEE`
     means the file lacks the designee, and start is refused as
     `JoinFileStale`. So is a `FOREIGN_LINEAGE` from a member that admits it
     as designee. Otherwise a refusal lasting `STALL_PERIOD` (20 s) writes
     `RDB-LOG-0309` with `retry=true` and the latest refusal's existing
     reason, `unavailable` or `not_designee`, repeated every 60 s
     (`replication_follower_refusal.rs`).
   - **ADR-0414.** This amends ADR-0414 Amendment 1 decision 2 and Amendment
     3 decision 2, under which `NOT_DESIGNEE` on a first bootstrap ended
     start. ADR-0414's review trigger on join address lists is answered
     explicitly: no list or field is added, since the file already records
     every member, and no membership is pulled. Once a store exists the node
     follows its applied designation, as today.
5. **What still refuses.**
   - `FOREIGN_LINEAGE`, with nothing written because the check precedes the
     hold: another database or catalog; an epoch above the lineage L is
     matched against; and any incarnation that is neither the source's own
     nor the one predecessor its fact names. That includes a sibling another
     `Fork` minted, a file two or more `Fork`s old, and a newer incarnation
     than the source holds.
   - A source that is not the designee answers `NOT_DESIGNEE` (ADR-0414
     Amendment 3). One deposed but not yet aware of it is write-fenced or
     retired and refuses the hold (Amendment 3 decision 5).
   - A registration with progress past the anchor gets `bootstrap_not_permitted`.
6. **A stale join file.** ADR-0414 Amendment 2 decision 3 now reads: a file
   is stale when every other member it records answers `NOT_DESIGNEE` in one
   round, or the designee answers `FOREIGN_LINEAGE` under decision 1. A file
   that records the current designee and the incarnation it forked from is
   current, whichever member it names as designee. A foreign, sibling or
   older file is still `JoinFileStale` with the same remedy.
7. **Safety.** The request lineage only gates the open. It never becomes
   the artifact's lineage, a registration's lineage or a hold, so custody is
   Amendment 3 decision 5's: one bootstrap hold per hold id, one phase per
   registration, one rebuild per node. A predecessor names one history: a
   `Fork` writer starts at its anchor (decision 1), and its fact binds the
   exact predecessor tail. Admitting it therefore admits no second writer's
   history. An empty node discards nothing, and a stored node is swapped only
   as a prefix. An epoch step during the transfer leaves the artifact's
   lineage continuing into the stepped one, which attaches at the later
   point (ADR-0403 decision 6). If a `Fork` happens during the transfer, the
   old source is write-fenced and custody refuses its artifact. The receiver
   discards a sibling its vote no longer maps to (decision 3) and retries
   with the lineage decision 3 here gives it. For a joiner whose file was one
   `Fork` old, that lineage is now two `Fork`s back, so it is refused as
   stale. This fails closed.
8. **Text.** The acceptance commit appends to SPEC `CPC-029`: "A bootstrap
   request MUST be admitted only for a lineage of the source's database and
   catalog that continues into its current lineage or into the predecessor
   its current incarnation's inheritance fact names; the artifact MUST be cut
   on the source's current lineage, and any other request lineage MUST be
   refused as `FOREIGN_LINEAGE`."
9. **Design tests.** Interface safety: no application, CLI, MCP, SDK,
   protocol or configuration surface changes. No caller chooses the lineage
   an artifact is cut on, and nothing lets a request name a history the
   source did not continue. Scale: one audit-row read per bootstrap open.
10. **Package and checks.** WP-984 implements this amendment within its
    allowed paths. The proofs are real-daemon tests in
    `tests/replication_control_plane/`, RED on the unpatched build first and
    tagged `CPC-029`:
    - `a_fork_with_an_empty_learner_bootstraps_it_and_then_counts_it`
      (Amendment 3), asserting also that the request named the predecessor
      incarnation and the learner's store holds the designee's.
    - `a_bootstrap_naming_a_lineage_the_source_does_not_continue_is_refused`:
      an empty joiner whose file names a sibling incarnation, one two `Fork`s
      old, or another database is refused `FOREIGN_LINEAGE` and refuses start
      as `JoinFileStale`. The source writes no bootstrap hold, and the
      registration bytes are unchanged.
    - `an_empty_joiner_whose_named_designee_is_dead_bootstraps_from_the_new_designee`:
      after a `Fork`, a joiner starts from a file naming the killed former
      designee. It bootstraps from the new designee, found among the file's
      members, and attaches. A member that is not the designee admits nothing
      and writes no bootstrap hold. With every member but the dead one
      answering `NOT_DESIGNEE`, from a file that lacks the designee, start is
      refused as `JoinFileStale`.

### Amendment 5: a designee tells a member to retry, cross or rebuild (accepted 2026-12-02)

WP-984 found at 00106e9c0 that a member behind a `Fork` anchor never
rebuilds. Its follower open of the predecessor lineage is refused
`FOREIGN_LINEAGE`, which starts a crossing (`replication_follower_worker.rs:164-182`).
The designee sends the anchor only to a `Tail` open exactly at the
predecessor tail its inheritance fact names (`replication_source.rs:913-934`,
`changelog_v3_cursor.rs:1169`). It refuses every other point with
`FOREIGN_LINEAGE` again. Over gRPC that refusal is the stream's first item,
which `try_cross_fork_anchor` maps to `Unavailable` (`daemon_follower.rs:727-731`).
The member logs `fork-crossing-unreachable` and retries forever. The same
answer also came, transiently, from a designee that was still promoting: in
32 of 35 crossing attempts in a passing test, a later retry crossed. One
code meant both "wait" and "rebuild". Raft separates them: a follower that
lacks entries the leader has compacted gets `InstallSnapshot`, and a node
that is not yet serving as leader answers nothing a follower acts on.

1. **Ready.** A `Fork` designee is ready for its new lineage when its
   applied latest designation names it, its promotion for that designation
   has succeeded, its published snapshot's lineage is the designation's, and its
   registrations (decision 4) have committed. Until then it answers every
   member stream (tail, follower, bootstrap and attach) `UNAVAILABLE`, with
   nothing written. A designee whose generation is still promoting has no
   replication service and already answers unavailable at the transport
   (`stream_changelog`'s not-ready status), which the member reads the same
   way. A designee that serves a snapshot which cannot yet give the answers
   below, because its lineage is not the designation's or it cannot read its
   anchor and minting fact, answers `UNAVAILABLE` too. It never answers
   `BEHIND_FORK_ANCHOR` or `FOREIGN_LINEAGE` before it is ready.
2. **The answers.** A ready designee classifies a tail or follower open from
   its own retained state. The request gives a lineage L and a point p. The
   inheritance fact that minted the designee's incarnation (Amendment 4
   decision 1) names a predecessor lineage P and its tail T.
   - If L continues into the designee's current lineage, the open proceeds
     as today.
   - If L has P's database, catalog and incarnation, continues into P
     (ADR-0403 decision 6), and p is exactly T, the designee sends the
     anchor alone (decision 2). This now applies to a follower open as well,
     with no acknowledgement half.
   - If L has P's database, catalog and incarnation, continues into P, and
     p's sequence is below T's, the designee answers
     `REPLICATION_REFUSAL_BEHIND_FORK_ANCHOR = 14` (`behind_fork_anchor`).
     Under decision 1 the node is a prefix, so a rebuild discards nothing.
     The answer writes nothing and comes before any hold check.
   - Any other open is answered `FOREIGN_LINEAGE`: another database or
     catalog, a sibling incarnation, one two or more `Fork`s old, or a newer
     one. A point on P at or past T's sequence other than T is past its fork
     point. Decision 10 governs it, and until its truncation path gives it
     an answer of its own it is refused `FOREIGN_LINEAGE`. That fails closed
     with the node's data kept.
   Bootstrap admission is Amendment 4's, unchanged.
3. **The member's action.**
   - **Anchor.** The member crosses in place (decision 2). The receiver
     already ends its stream on a frame of another incarnation
     (`replication_follower_receiver.rs:738`), and that frame alone now
     starts a crossing.
   - **`BEHIND_FORK_ANCHOR`.** The member does not retry the open. It writes
     `RDB-LOG-0309` once, with `retry=false`, reason `behind_fork_anchor` and
     fix `check_cluster_status_for_the_rebuild_from_the_designee`. Then it
     rebuilds under its anchor registration (decision 3, Amendment 3)
     without an operator step, naming its own lineage P (Amendment 4). It
     writes `RDB-LOG-0310` once it re-attaches. Before the swap the receiver
     checks that its own tail is a prefix of the validated store's
     predecessor tail (Amendment 4 decision 2). Otherwise it fails closed and
     keeps its store.
   - **`UNAVAILABLE`**, a typed refusal or the transport's. The member keeps
     its store and retries the open at the worker's bounded backoff (250 ms
     doubling to 30 s). It neither crosses nor rebuilds. A refusal lasting
     `STALL_PERIOD` writes `RDB-LOG-0309` with `retry=true` and reason
     `unavailable`, as today.
   - **`FOREIGN_LINEAGE`.** The member neither crosses nor rebuilds. It keeps
     its store and stops replicating, and it writes `RDB-LOG-0309` at once
     with `retry=false` and reason `foreign_lineage`, as other terminal
     refusals do. `FOREIGN_LINEAGE` no longer starts a crossing.
   - A typed refusal that arrives as a stream's first item is the same
     answer as one returned by the open. `try_cross_fork_anchor` and the
     worker decode it rather than map it to `Unavailable`.
4. **`BOOTSTRAP_NOT_PERMITTED`.** The two refusals do not overlap.
   `BEHIND_FORK_ANCHOR` answers a stream open, and `BOOTSTRAP_NOT_PERMITTED`
   answers the bootstrap that follows it. A member behind the anchor has
   streamed nothing under the new epoch, so its registration is still at
   the anchor and Amendment 3 decision 1 admits its bootstrap. If that
   bootstrap is refused `BOOTSTRAP_NOT_PERMITTED`, its registration has
   progress, so its store was lost or replaced. Amendment 3 decision 6
   applies: the member is terminal and is removed and added again. A
   bootstrap refused `UNAVAILABLE`, or over the source's limits, is retried
   (decision 3). If the vote moves to a newer designee during the rebuild,
   the member discards the sibling (decision 3) and starts again at decision
   2 with the newer designee.
5. **Crash.** The answer writes nothing on either side. A member killed
   after `BEHIND_FORK_ANCHOR` reopens, gets the same answer, and resumes any
   rebuild from its durable intent and page (decision 3, Amendment 3
   decision 7).
6. **Text.** The acceptance commit appends to SPEC `CPC-029`: "Until its
   applied latest designation names it, its promotion has succeeded, its
   published lineage is that designation's and its registrations under
   `CPC-012` have committed, a `Fork` designee MUST answer every member
   stream `UNAVAILABLE`. A ready designee MUST answer a tail or follower open
   of the predecessor lineage its minting inheritance fact names with that
   anchor alone at exactly the fact's predecessor tail, and as
   `BEHIND_FORK_ANCHOR` below it. It MUST answer any other tail or follower
   open of an incarnation other than its own as `FOREIGN_LINEAGE`, writing
   nothing for any of these. A member MUST rebuild under this requirement on
   `BEHIND_FORK_ANCHOR`, MUST retry `UNAVAILABLE` with bounded backoff
   without crossing or rebuilding, and MUST neither cross nor rebuild on
   `FOREIGN_LINEAGE`."
7. **Design tests.** Interface safety: the only change to the application,
   CLI, MCP or SDK surface is one output-only refusal value on the member
   replication protocol, with its descriptor, client vectors and schema
   hashes. No caller, member or setting chooses between crossing, retrying
   and rebuilding. The source decides from its own retained fact, and the
   receiver checks again that its tail is a prefix before it discards
   anything. No answer lets a member discard a frame past its fork point.
   Scale: the minting-fact read Amendment 4 already makes, once per open of
   the predecessor lineage, and an in-memory readiness check.
8. **Package and checks.** WP-984 implements this amendment within its
   allowed paths. The proofs are real-daemon tests in
   `tests/replication_control_plane/`, RED on the unpatched build first and
   tagged `CPC-029` and `CPC-011`:
   - `a_member_behind_minimum_resume_bootstraps_under_its_anchor_registration`
     (Amendment 3, not yet written) also asserts the following. Once the
     designee is ready, the member's open is answered
     `BEHIND_FORK_ANCHOR`. It logs `RDB-LOG-0309` once with `retry=false`
     and reason `behind_fork_anchor`, and never retries a crossing. It is rebuilt and
     attaches. RED: it retries the crossing forever.
   - `a_member_at_the_tail_crosses_in_place_after_a_slow_promotion`: the
     designee is held after its cutover commits and before it is ready.
     While it is held, a voter exactly at the predecessor tail is answered
     only `UNAVAILABLE` and does not cross. After release it crosses in
     place, writes no bootstrap hold or rebuild intent, and its
     acknowledgement releases the retried write. RED: the held designee
     answers `FOREIGN_LINEAGE`, or sends the anchor before it is ready.
   - `a_foreign_lineage_is_refused_and_neither_crossed_nor_rebuilt`: after
     a `Fork`, the designee answers `FOREIGN_LINEAGE` as the first item to
     each of these member streams: another database, another catalog, and
     an incarnation that is neither its own nor the one its fact names. It
     writes no bootstrap hold, and the registration bytes are unchanged. In
     `tests/replication_follower/`, a follower whose source answers its
     crossing `FOREIGN_LINEAGE` logs `RDB-LOG-0309` at once with
     `retry=false`, writes no rebuild intent, and leaves its store
     byte-identical. RED: it retries forever.
   The fixtures commit adds `REPLICATION_REFUSAL_BEHIND_FORK_ANCHOR = 14`
   with its descriptors, client vectors and schema hashes for human fixture
   review. The handbook's `RDB-LOG-0309` reasons gain `behind_fork_anchor`.
9. **Clarification (accepted 2026-12-02).** Decision 2 classifies only an open
   that has passed the earlier checks in their existing order: authentication
   and authorisation, then catalog support. An open for another database is
   refused `AUTHORIZATION_DENIED` by its database-scoped credential, and one
   for an unsupported catalog `UNSUPPORTED_CATALOG`, before any lineage is
   read, so no lineage is disclosed to a caller those checks refuse. Every one
   of these refusals writes nothing and leaves the member's store as it was.
   Proof 3's source-side streams are accordingly an incarnation that is
   neither the designee's own nor the one its fact names, answered
   `FOREIGN_LINEAGE`, and another database and another catalog, answered by
   their earlier refusals.

### Amendment 6: a bootstrap receiver judges the sender, not the artifact (accepted 2026-12-02)

WP-984 found on 2026-12-02, confirmed by trace, that a bootstrap cannot
complete across an epoch step. A source killed at "begun" restarts and is
designated `Continue` at epoch 4. The joiner's vote moves to 4. The source
resumes its existing artifact, cut at epoch 3, as Amendment 3 decision 5
requires. The receiver's `validate_manifest`
(`replication_receiver_connection.rs`, `vote.admits_frame_epoch`) judges the
manifest's own epoch and refuses it as terminal `STALE_EPOCH`. The rebuild
swap (`replication_bootstrap_receiver.rs`) compares the same epoch. Amendment 3
decision 5 and Amendment 4 decision 7 require this case to complete. Decision
3 requires a sibling from a deposed source to be discarded. A manifest carries
no sender epoch, so the receiver cannot tell the two cases apart. Raft's
`InstallSnapshot` carries the leader's current term. The follower judges the
sender by that term, not by the snapshot's age.

1. **The statement.** `riffdb.v1` gains `message ReplicationSenderLineage {
   bytes database_id = 1; uint64 history_incarnation = 2; uint64
   leadership_epoch = 3; bytes catalog_digest = 4; }`. The fields have the
   encodings and bounds of `StreamChangelogRequest` fields 2, 3, 4 and 6.
   `StreamChangelogResponse` gains `ReplicationSenderLineage sender_lineage =
   10`, which is present on a `bootstrap_manifest` item and on no other item.
   The source sets it in `BootstrapItems::next_item` when it emits the
   manifest. Its value is the lineage of the published snapshot that item's
   `check_current` read, which is the sender's current lineage, as a V3 frame
   header's epoch is (ADR-0403 decision 6). The service item becomes
   `ReplicationItem::BootstrapManifest { manifest, sender }`. Every bootstrap
   open, begin or resume, sends the manifest first, so every stream states
   the lineage. The manifest (`replication_bootstrap_receipt/v1`) keeps its
   bytes. A resume still echoes it exactly, and it still records the lineage
   the artifact was cut on.
2. **No shim.** `REPLICATION_PROTOCOL_REVISION` becomes 3, and `REP-010`
   applies. A source refuses an open whose revision is not 3 as
   `UNSUPPORTED_FORMAT`, after authentication and authorisation and before
   any lineage read or write. A receiver refuses a first response whose
   revision is not 3, or a manifest item without `sender_lineage`, as
   `UNSUPPORTED_FORMAT`. It refuses `sender_lineage` on any other item as
   `CORRUPT_HISTORY`, as it refuses `source_head` off a frame today. Stores
   and ADR-0380 decision 19's offline upgrade are unchanged.
3. **Receiver order.** The receiver checks the manifest item of every
   bootstrap stream after the transport has authenticated the member
   (ADR-0393), in this order. This is Amendment 5 item 9's order:
   authentication, then catalog, then lineage. A failure writes nothing: no
   stage is created, no page is appended, and a recovered transfer is left
   unchanged.
   1. Format, under decision 2.
   2. Catalog: the stated digest is this binary's catalog V3. Otherwise
      `UNSUPPORTED_CATALOG`.
   3. Database: the stated database id is the request's. Otherwise
      `FOREIGN_LINEAGE`.
   4. Sender: under a control plane, the vote admits the stated epoch
      (`admits_frame_epoch`). Otherwise `STALE_EPOCH`. This check is not
      terminal. The receiver keeps its transfer and treats the answer as
      `UNAVAILABLE`: it moves to the next member (Amendment 4 decision 4) or
      retries with backoff (Amendment 5 decision 3).
   5. Request and manifest: Amendment 4 decision 2's checks and the hold id,
      as today. The test of the manifest's own epoch against the vote is
      removed. Within one incarnation the request epoch must still be at or
      below the manifest's.
   6. Manifest and sender: the manifest's lineage continues into the stated
      lineage (ADR-0403 decision 6). Otherwise `CORRUPT_HISTORY`. Custody
      cuts and keeps an artifact only on a lineage that continues into the
      source's current one (Amendment 3 decision 5), so a statement that
      fails this check comes from a faulty source.
   7. On a resume, the manifest equals the recovered one. Otherwise
      `CORRUPT_HISTORY`, as today.
4. **An epoch that moves during a stream.** A statement holds for one stream
   and is never persisted. On the source, `check_current` also requires the
   published lineage to equal the stated one. If it does not, the source
   ends the stream as `UNAVAILABLE` before the next item, writing nothing.
   On the receiver, before it appends each page, it repeats step 4 against
   the stream's statement. If the vote has moved above the stated epoch, it
   ends the stream and keeps its durable pages. In either case it resumes
   from its durable page. The resume's manifest item states the lineage
   again, and steps 1 to 7 run again. Raft likewise checks the term on every
   `InstallSnapshot` chunk.
5. **Swap and attachment.** In decision 3 and `CPC-029`, "while its vote
   maps to the source's epoch" means the epoch the latest stream stated,
   checked under the 4.1 report lock. If the vote is above that epoch, the
   receiver does not swap. It resumes at its final page (`after_page` equal
   to the page count, which returns the manifest and then the end of the
   stream) to get a fresh statement. A restart does the same. It then
   attaches at the fence, or at the later point its vote tailed to
   (Amendment 3 decision 5, Amendment 4 decision 7). ADR-0403 decision 6
   judges the frames of that attachment.
6. **Discard.** The pre-contact check of a recovered transfer in
   `connect_inner` (F-196) no longer discards by epoch. It runs only step 5.
   A source that does not hold the artifact a resume names answers the
   resume `INVALID_POSITION`, writing nothing. The receiver discards its
   sibling, writing nothing else, when a member serving the bootstrap gives
   that answer, and begins again under Amendment 3 decision 1. After a
   `Fork` this is the new designee's answer (Amendment 3 decision 5). A
   sender refused at step 4, including a deposed source, never causes a
   discard.
7. **Outcome.** A resume from the same source across an epoch step
   completes. A `Fork` sibling, or any sender whose epoch the vote does not
   admit, is refused at step 4 with nothing written. A sender whose stated
   lineage the artifact does not continue into is refused at step 6. The
   receiver adopts nothing a current designee does not hold: the artifact is
   a prefix of the sender's current lineage, and the receiver tails to the
   vote-admitted point before it attaches. The statement has the same trust
   as a frame header: it comes from an authenticated member that serves as
   designee.
8. **Text.** The acceptance commit appends to SPEC `CPC-029`: "Every
   bootstrap stream, at its begin and at each resume, MUST state the
   sender's current lineage with its manifest. A receiver MUST accept the
   artifact only when its vote admits the stated epoch and the manifest's
   lineage continues into the stated lineage, MUST NOT refuse an artifact
   because the artifact's own epoch is below its vote, and MUST NOT persist a
   statement; the source's epoch under which a rebuilt store is swapped in is
   the epoch the latest stream stated."
9. **Design tests.** Interface safety: no application, CLI, MCP, SDK or
   configuration surface changes. The change is one output-only field on
   the member replication protocol and its revision. The source sets the
   field from its own state, never from a request. No caller, member or
   setting chooses the epoch an artifact is judged by, and the statement
   only lets a receiver finish an artifact that continues into a lineage its
   vote admits. Scale: at most 72 bytes per bootstrap stream, one atomic load
   per page and one comparison per `check_current`.
10. **Package and checks.** WP-984 implements this amendment within its
    allowed paths. The fixtures commit regenerates, for human fixture review,
    the `riffdb.v1` descriptor sets, `public-schema-hashes.txt`,
    `schema-inventory.txt` and `public-validation-v1.rs.in` under
    `fixtures/proto/` and `crates/riffdb-proto/fixtures/`, and the generated
    `riffdb-proto` sources. No golden vector changes. The manifest, page and
    frame vectors and the durable registries keep their bytes, and
    `public-client-vectors.txt` gains no enum value. The proofs are each RED
    on the unpatched build first and tagged `CPC-029`:
    - `a_bootstrap_resumed_across_an_epoch_step_completes`, in
      `tests/replication_control_plane/` and also tagged `CPC-011`. This is
      the crash-matrix step. The source is killed after the begin commits,
      restarts and is designated `Continue` at E+1, and the joiner's vote
      moves to E+1. The joiner resumes the artifact cut at E with a
      byte-identical manifest and one bootstrap hold. The stream states
      E+1. The joiner completes, attaches at the fence or a later point, and
      reads every quorum-acknowledged commit. RED: terminal `STALE_EPOCH`.
    - `a_bootstrap_from_a_sender_the_vote_does_not_admit_writes_nothing`, in
      `tests/replication_control_plane/`. A joiner has transferred part of
      an artifact from the primary at E. A `Fork` designates another voter
      at E' while the old primary, cut off from the control plane, still
      serves the joiner. Its resume there is refused at step 4, and the
      stage bytes and page count are unchanged. The new designee answers the
      resume `INVALID_POSITION`. The joiner discards the sibling, bootstraps
      from the new designee and attaches. RED: `STALE_EPOCH` ends start.
    - `a_sender_statement_the_artifact_does_not_continue_into_is_refused`, in
      `tests/replication_follower/`. The test relay rewrites a real
      primary's `sender_lineage` to an epoch below the manifest's, to
      another incarnation, and to absent. The follower refuses each with
      `CORRUPT_HISTORY`, or `UNSUPPORTED_FORMAT` when the field is absent,
      and writes no stage or page. With the statement unchanged, the
      bootstrap completes. RED: the unpatched receiver ignores the field and
      completes.

### Amendment 7: a member that is not the designee names it (accepted 2026-12-03)

WP-984 found on 2026-12-03 that Amendment 4 decision 10's dead-designee test
contradicts decision 6. The test refuses start as `JoinFileStale` when every
member but the dead one answers `NOT_DESIGNEE`. A crash test showed that rule
firing falsely. The named designee was the real designee, killed and
restarting, and the survivors, still within the lease of its contact (ADR-0414
Amendment 4 decision 1), truthfully answered `NOT_DESIGNEE`. That answer names
no node (ADR-0414 Amendment 3 decision 1), so the joiner cannot tell this
round from one whose file lacks the designee. Across an epoch step two members
can also each truthfully answer `NOT_DESIGNEE` for different designations.
WP-984 retries unless every other member, the named one included, answers
`NOT_DESIGNEE` (`daemon_follower.rs`), which is decision 6. A Raft follower
that refuses a client names the leader it knows (`leaderHint`), as etcd's
not-leader answer does. This applies that hint.

1. **The hint.** `StreamChangelogResponse` gains `uint64 designee_node_id =
   11`. It is set, nonzero, exactly when the item is `refusal` with
   `REPLICATION_REFUSAL_NOT_DESIGNEE`, and is absent on every other response.
   Its value is the `ControlNodeIdV1` (a nonzero `u64`) that the answering
   member's applied latest `DesignatePrimary` names. That is the designation
   the same standing read found current under ADR-0414 Amendment 4 decision 2.
   `DesigneeStanding::NotDesignee` and `ReplicationFailure::NotDesignee` carry
   the id, so the value and the known-leader check come from one read. A
   member that fails that rule answers `UNAVAILABLE` with no hint, as today.
   The hint is never taken from a request, never persisted, and names no
   endpoint, address or TLS identity.
2. **Revision 3, no shim.** The field is part of
   `REPLICATION_PROTOCOL_REVISION` 3 (Amendment 6 decision 2). Neither has
   shipped, so no further revision is taken. A receiver refuses a
   `NOT_DESIGNEE` refusal without `designee_node_id` as `UNSUPPORTED_FORMAT`,
   and the field on any other response as `CORRUPT_HISTORY`, as Amendment 6
   decision 2 does for `sender_lineage`.
3. **Who sees it.** `NOT_DESIGNEE` keeps its place in the order (ADR-0414
   Amendment 3 decision 1): it is given only on the cluster listener, after
   authentication, the revision check and the member binding of ADR-0393
   decisions 4(e) and 8. A non-member, a caller on the application listener,
   or a stream refused earlier gets that earlier answer and no hint. The hint
   is a member's node id, which the bound member's applied membership, or a
   joiner's file, already records. ADR-0414 Amendment 3 decision 1's "It names
   no other node and no endpoint." becomes "It names the designee's node id
   (ADR-0410 Amendment 7) and no endpoint."
4. **The joiner's rule.** Decision 6's stale condition, and Amendment 4
   decision 4's "Giving up" bullet with it, now read: a round shows the file
   stale when every other member the file records answers `NOT_DESIGNEE`,
   every hint names the same node, and the file records no member with that
   node id; or when the designee answers `FOREIGN_LINEAGE` under decision 1.
   Every other round is retried with the existing backoff and `RDB-LOG-0309`
   stall reporting, and never refuses start:
   - A hint naming a member the file records means the file is current. The
     next round opens first to that member, under its recorded TLS identity,
     then to the rest in node id order. A node never opens to itself.
   - Hints that name different nodes, which can happen across an epoch step,
     show nothing. That round is retried.
   - A round with any `UNAVAILABLE` answer is not stale (ADR-0414 Amendment 4
     decision 4, unchanged). So a named designee that is down never makes its
     file stale: the survivors' hints name it, and the joiner joins once it,
     or another designee the file records, admits it.
   The hint orders opens and gates the verdict, and grants nothing. The
   joiner opens only to members its file records, and only the applied
   designee admits (Amendment 4 decision 4). A member with a store ignores
   the hint and re-reads its applied designation (ADR-0414 Amendment 3
   decision 3).
5. **Amendment 4 decision 10.** In its third proof, "With every member but
   the dead one answering `NOT_DESIGNEE`, from a file that lacks the
   designee, start is refused as `JoinFileStale`." becomes: "Every
   `NOT_DESIGNEE` answer the joiner receives names the new designee, which
   the file records, and the joiner never refuses start as `JoinFileStale`.
   A file that lacks the designee is Amendment 7's second proof."
6. **Text.** The acceptance commit appends to SPEC `CPC-030`: "A member that
   answers `NOT_DESIGNEE` MUST name in that answer the node id of the
   designee its applied latest designation names, from the view the
   known-leader rule admitted, and MUST give it only on a stream bound to a
   member on its cluster listener. A joiner MUST treat a round as showing its
   join file stale only when every other member the file records answers
   `NOT_DESIGNEE` naming the same node and the file records no member with
   that node id, or when the designee answers `FOREIGN_LINEAGE`; a round
   whose answers name a member the file records, or name different nodes,
   MUST be retried."
7. **Design tests.** Interface safety: no application, CLI, MCP, SDK or
   configuration surface changes. The change is one output-only field on the
   member replication protocol, within revision 3. The source sets it from
   its own applied state under the known-leader rule, never from a request.
   No caller or setting chooses it, and it lets no joiner open to a node its
   file does not record or skip any check. A stale verdict now needs strictly
   more evidence than before. Scale: at most 11 bytes on a terminal refusal,
   and one comparison per answer in a round of at most
   `MAX_CONTROL_MEMBERS_V1 - 1` opens.
8. **Package and checks.** WP-984 implements this amendment within its
   allowed paths. The fixtures commit regenerates, with Amendment 6's, the
   `riffdb.v1` descriptor sets, schema hashes, schema inventory and public
   validation fixtures, and the generated `riffdb-proto` sources, for human
   fixture review. The proofs are real-daemon tests in
   `tests/replication_control_plane/`, each RED on the unpatched build first
   and tagged `CPC-030`:
   - `an_empty_joiner_whose_named_designee_is_restarting_joins_after_it_returns`.
     Three voters run, and a join file names the designee A. A is killed and
     a test hook holds the survivors' election. Within the lease an empty
     joiner starts from the file. Each survivor answers it `NOT_DESIGNEE`
     naming A, and the joiner does not refuse start. A restarts and the hook
     is released. The joiner bootstraps from the member then designated and
     attaches. RED: the answers carry no designee node id.
   - `a_join_file_lacking_the_designee_is_refused_on_agreeing_hints`. The
     joiner's file omits the designee D's member record and names a live
     voter as designee. Every member the file records answers `NOT_DESIGNEE`
     naming D. The joiner refuses start as `JoinFileStale` with the remedy.
     No bootstrap hold is written, and the registration bytes are unchanged.
     RED: the answers carry no designee node id.
   - `an_empty_joiner_retries_a_round_whose_designee_hints_disagree`. With
     the second proof's file, a test hook makes one member name another node
     the file does not record. The joiner retries for at least two rounds
     without refusing start. After the hook is released, the hints agree and
     it refuses start as `JoinFileStale`. RED: the joiner refuses start in
     the first round.

### Amendment 8: a member past its fork point is told to truncate after its receipt (accepted 2026-12-03)

On 2026-12-03 the maintainer ruled how ADR-0387 decision 10's automatic
truncation runs. The primary decides at the member's stream open, where it
already decides `FOREIGN_LINEAGE` today. It first commits, through the commit
coordinator, an audited receipt. Then it tells the member to truncate. Every
other member past the fork point is refused as `history_diverged`. No request
path and no operator step is added. The member truncates by decision 3's
sibling-store path, since U9 is false. Accepted `CPC-029`, however, answers
every open of another incarnation that is not at or below the predecessor
tail `FOREIGN_LINEAGE`, and forbids a member to rebuild on that answer.
Amendment 5 decision 2 also answers `FOREIGN_LINEAGE` past the tail, and the
code says so: "only suffix truncation may answer it"
(`changelog_v3_cursor.rs`, `fork_answer`). This amendment carves that case
out of `CPC-029`.

WP-984 first proposed that the member state its fork-point hash and its first
suffix receipt's hash in the open. A follower cannot do that. It keeps no
history and retains no receipt (`store_follower.rs`, `apply_inner`: "without
copying the source-only history population into a follower database"). Only
its tail point is durable. Decision 1 already makes the statement
unnecessary. Two stores of one incarnation differ only in length, so a store
of the predecessor incarnation whose tail is above the predecessor tail holds
that tail as its fork point. Raft's log matching works the same way: a
follower whose log is longer at the leader's index is truncated without
stating its suffix. V3 history hashes chain each receipt to the one before
it, so the node's tail hash binds every receipt of the range to the fork
point.

1. **Past the fork point.** A ready `Fork` designee (Amendment 5 decision 1)
   classifies a tail or follower open whose lineage has the database, catalog
   and incarnation of the predecessor lineage P that its minting fact names
   (any epoch), at a point whose sequence is above that fact's predecessor
   tail T. The open is past the fork point, which is T. An open at T's
   sequence with a different hash is diverged (decision 1). Every other
   classification of Amendment 5 decision 2 is unchanged: exactly T crosses,
   below T rebuilds, and any other incarnation is `FOREIGN_LINEAGE`.
2. **Automatic only under quorum.** For a follower open past the fork point
   that is bound to a member on the cluster listener (ADR-0393 decision 8) and
   names that member's registration hold, the designee checks its applied
   designation chain (`MAX_DESIGNATION_CHAIN_V1`). Every designation that
   governs an epoch from T's epoch through the open's lineage epoch must be
   retained and carry quorum mode (annex 4.8). It verifies nothing else: the
   fork point is T by decision 1, and the range end is the open's own point.
   If the check fails, or the open is a tail open, or the stream is not bound
   to a member, the answer is `HISTORY_DIVERGED`, unless decision 10's
   permission covers it. The member's statement is
   its request lineage and its `after` point, which every open already
   carries. `StreamChangelogRequest` gains no field.
3. **The receipt.** When the check passes, the designee commits one record
   through the commit coordinator before it answers. The record uses the
   intent pattern of Amendment 1's registration (a `ControlRegistrationIntent`
   sibling), under the `riffdb-control-plane` principal with the
   `ControlPlane` origin and the designation epoch. The coordinator re-checks,
   inside the write transaction and under the report lock, that the latest
   applied designation names this node at the store's epoch and that the
   vote maps to it. `StoredReplicationAdministrationV1` gains
   `ACTION_DISCARD_SUFFIX = 4` and a `StoredSuffixDiscardV1 suffix_discard =
   14`. Its fields are the member's node id; P's incarnation and the open's
   lineage epoch; the fork point T (sequence and history hash, from the
   fact); and the range (T's sequence + 1 through the open's sequence). The
   range's first digest is T's history hash, and its last and chained digest
   is the open's history hash, which chains the range to T. It also records
   `accepted_loss`, which is false on this path. The target is the member's
   registration, and before and after are its hold, unchanged. The receipt
   is idempotent by node id, P's incarnation, and the range end's sequence
   and hash. A repeated open finds the receipt, commits nothing, and answers
   again. Like any history it is in the primary's backups
   and archives (annex 4.6).
4. **The answers.** `ReplicationRefusal` gains
   `REPLICATION_REFUSAL_TRUNCATE_SUFFIX = 15`, given only after the receipt
   is durable, and `REPLICATION_REFUSAL_HISTORY_DIVERGED = 16`. Like
   `BEHIND_FORK_ANCHOR`, each names no node, hold or position. Both are in the
   order of Amendment 5 decision 2, before any hold check, and
   `TRUNCATE_SUFFIX` comes after the member binding. A receiver of revision 3
   maps each to its own `ReplicationFailure` and `RDB-LOG-0309` reason,
   `truncate_suffix` or `history_diverged`.
5. **The member.** On `TRUNCATE_SUFFIX` the member computes the receipt's
   key from its own state: its node id, its incarnation and its tail, and T
   from its applied `Fork` designation's anchor. It writes the CRC rebuild
   intent (decision 3), naming that key instead of an empty range. It then
   bootstraps a sibling store under its registration, whose hold is at the
   anchor (Amendment 3), validates it, swaps it in by rename and directory
   fsync, keeps the old store until the sibling validates, removes the intent
   and re-attaches. A crash resumes from the intent. The node never removes a
   frame outside the receipt's range: the swap replaces a store whose tail is
   the range end with the designee's history. From the intent to
   re-attachment it serves no read, sends no acknowledgement and reports its
   pre-truncation store (annex 4.6). On `HISTORY_DIVERGED` the member keeps
   its data, neither crosses nor rebuilds, reports `history_diverged`, and
   reopens with the existing bounded backoff, so that a later `riffdb follower
   rebootstrap` receipt (ADR-0387 decision 12) reaches it at its next open.
   Without a receipt, a member past its fork point is never rebuilt
   (`CPC-029`).
6. **Revision 3, no shim.** Both values join `REPLICATION_PROTOCOL_REVISION`
   3 (Amendments 6 and 7). Revision 3 has not shipped: v0.2.5 and `main`
   carry revision 2. So `REP-010` needs no further revision.
7. **Text.** The acceptance commit changes SPEC. In `CPC-029`, "It MUST
   answer any other tail or follower open of an incarnation other than its
   own as `FOREIGN_LINEAGE`, writing nothing for any of these." becomes "It
   MUST answer a tail or follower open of that predecessor incarnation above
   that tail under `CPC-019`, and any other tail or follower open of an
   incarnation other than its own as `FOREIGN_LINEAGE`, writing nothing for
   any of these except `CPC-019`'s receipt." `CPC-019` gains: "A ready `Fork`
   designee MUST commit that receipt, and only then answer `TRUNCATE_SUFFIX`,
   for a follower open bound to a member that names the predecessor
   incarnation its minting fact names above that fact's predecessor tail, when
   every epoch from that tail's through the open's lineage epoch was
   designated under quorum; it MUST answer every other open above that tail
   `HISTORY_DIVERGED`. The receipt's first digest MUST be the history hash at
   the fork point, and its last and chained digest the node's tail history
   hash." Annex 4.6 step (2)'s "It asks the primary to record
   `SuffixDiscarded`" becomes "Its follower open past the fork point asks the
   primary to record the receipt (ADR-0410 Amendment 8)". Its step (2) hash
   check is met by decision 1.
8. **Design tests.** Interface safety: no application, CLI, MCP, SDK or
   configuration surface changes. No caller requests, forces or skips a
   truncation. The designee decides from its own retained fact and applied
   control state. A suffix of an epoch designated under local
   acknowledgement is never truncated automatically, and `riffdb follower
   rebootstrap` stays the only path that records accepted loss. Scale: one
   bounded chain walk per open past the fork point, one record per
   truncation, and one rebuild per node at a time under the existing limits.
9. **Package and checks.** WP-984 implements this amendment within its
   allowed paths. The fixtures commit regenerates, for human fixture review,
   the `riffdb.v1` and `riffdb.storage.v1` descriptor sets, schema hashes,
   schema inventory, public validation fixtures, client vectors, the adapter
   freeze and the generated `riffdb-proto` sources. The proofs are
   real-daemon tests in `tests/replication_control_plane/`, each RED on the
   unpatched build first and tagged `CPC-011` and `CPC-019`:
   - `a_deposed_primary_truncates_its_quorum_suffix_after_a_durable_receipt`.
     In a quorum cluster, a primary holds an unacknowledged suffix and is
     deposed. The new primary's audit holds exactly one receipt naming the
     node, T and the range, with T's hash as the first digest and the old
     tail's hash as the last. The node re-attaches, holds no suffix
     receipt's writes, and reads every quorum-acknowledged commit. A second
     open commits no second receipt. RED: the open is answered
     `FOREIGN_LINEAGE` and no receipt exists.
   - `a_truncation_killed_at_each_step_resumes_inside_its_receipt`. A kill
     after the receipt, after the intent, during the transfer, after
     validation, after the rename, and after the old store's removal each
     resumes. No read is served and no acknowledgement is sent before
     re-attachment, and the old store stays intact until the swap. RED: no
     intent is written.
   - `a_local_acknowledgement_suffix_is_refused_as_history_diverged`. The
     deposed primary's epoch was designated under local acknowledgement. The
     open is answered `HISTORY_DIVERGED`, no receipt is written, the store's
     bytes and tail are unchanged, and the node keeps reopening. RED: the
     answer is `FOREIGN_LINEAGE`.
10. **Accepted loss by `riffdb follower rebootstrap`.** A node answered
    `HISTORY_DIVERGED` rejoins through two audited records, never by
    changing one after it is committed.
    1. *The permission.* `riffdb follower rebootstrap <node>` sends
       `ChangeClusterRequest` arm `rebootstrap_member = 9` (a node id). Like
       the other arms, it is served by the leader, under the same operator
       authority (capability administration, promotion's authority, never an
       application role), with `request_id` idempotency and `ClusterRefusal`
       outcomes. Under a control plane the leader is the designated primary
       (ADR-0387 decision 5). A node that does not lead, or that leads but
       has not applied its own designation and admitted at it, refuses
       `NOT_LEADER` with the usual redirect, so no request is routed between
       nodes. The primary commits, through the commit coordinator, a
       `StoredReplicationAdministrationV1` record with
       `ACTION_PERMIT_ACCEPTED_LOSS = 5` and `StoredAcceptedLossPermissionV1
       accepted_loss_permission = 15`. That record names the node, P's
       incarnation and the primary's epoch, with the `Explicit` origin
       (request id and operator principal). In the same transaction it writes
       a source-only permission row keyed by node id. A node that is not a
       member is refused `UNKNOWN_MEMBER`. The designated primary itself is
       refused `REMOVES_DESIGNATED_PRIMARY`. A node with an outstanding
       permission is refused `IN_PROGRESS`, so a node has at most one.
    2. *Lapse.* A permission lapses when a receipt consumes it, when a later
       designation moves the store's epoch past the one it records, or when
       the node leaves the membership. A lapsed row covers nothing, and the
       next registration round removes it. There is no revoke command:
       removing the member revokes it.
    3. *The receipt.* At the node's next follower open bound to that member,
       an open that decision 2 would answer `HISTORY_DIVERGED` and that an
       unlapsed permission covers gets the decision 3 receipt instead. The
       receipt has `accepted_loss = true` and the range from the open's own
       point. In the same transaction the permission row is removed. The
       open is then answered `TRUNCATE_SUFFIX`. Without a covering
       permission the answer stays `HISTORY_DIVERGED`. An open answered
       `FOREIGN_LINEAGE` (another database, catalog or incarnation) is never
       covered: such a node is removed and added again.
    4. *Rebuild whole.* The node runs decision 5 unchanged. It rebuilds
       whole, by bootstrapping a sibling store from the designee, not from
       T, as every truncation does (U9 is false, and no node holds the
       history below the anchor). That is the standard choice, as etcd
       re-adds a member with an empty data directory and Raft sends an
       InstallSnapshot.
    5. *Crashes.* A kill of the primary after the permission commits leaves
       the row: a retry under the same `request_id` replays the outcome, and
       one under a new id is refused `IN_PROGRESS`. A kill after the receipt
       commits and before the answer leaves the receipt and no permission:
       the next open finds the receipt under decision 3's idempotency and
       answers `TRUNCATE_SUFFIX` again. A kill of the node resumes from its
       intent (decision 5).
    6. *Text.* The acceptance commit adds to SPEC `CPC-011`:
       "`riffdb follower rebootstrap` MUST commit on the designated primary,
       under the operator authority and never an application role, an
       audited accepted-loss permission naming the node, at most one
       outstanding per node, which lapses when consumed, at the next
       designation, or when the node leaves the membership; the node's next
       follower open past its fork point MUST consume it by `CPC-019`'s
       receipt marked accepted loss, in one transaction, before the node
       rebuilds whole from the designee." It appends to decision 7's
       `CPC-019` sentence, after "designated under quorum", the words "or an
       accepted-loss permission under `CPC-011` covers the node".
    7. *Design tests.* The arm names a node, never an epoch, term, vote,
       designation or range. It cannot discard anything by itself; only the
       node's own open does that, past its fork point. It is the only path
       that records accepted loss. Scale: one row per member, and at most
       `MAX_CLUSTER_MEMBERS` rows.
    8. *Proofs*, in `tests/replication_control_plane/`, RED first and
       tagged `CPC-011` and `CPC-019`:
       - `a_diverged_member_rejoins_by_rebootstrap_with_an_accepted_loss_receipt`.
         A local-acknowledgement suffix is refused `HISTORY_DIVERGED`. The
         command commits one permission, with its provenance and audit. A
         replay under the same `request_id` commits nothing more, and a
         second request is refused `IN_PROGRESS`. The node's next open
         commits one receipt with `accepted_loss = true` and removes the
         row. The node rebuilds whole, re-attaches and holds no suffix
         write. RED: the arm does not exist.
       - `a_rebootstrap_permission_survives_a_primary_kill_and_is_consumed_once`.
         The primary is killed after the permission, and after the receipt
         and before the answer. Exactly one permission and one receipt
         exist, and the node re-attaches. RED: the arm does not exist.
       - `follower_rebootstrap_is_refused_for_application_roles_and_served_only_by_the_leader`.
         An application principal is refused authorization with nothing
         written. A non-leader member refuses `NOT_LEADER`. Only the
         operator authority of the other arms is admitted. RED: the arm does
         not exist.

### Amendment 9: a deposed primary probes its designee, then converts (accepted 2026-12-03)

WP-984 found at 3908f3342 that a primary deposed by a `Fork` never becomes a
follower. ADR-0353 decision 3's conversion admits only a same-incarnation
switchover anchor at `S_handoff + 1` (`SwitchoverAnchor::decode`, `admits`);
the `Fork` crossing only an attached follower at T, the minting fact's
predecessor tail; the follower runtime streams only from an attached store; and
`bind_member_source` starts a primary store holding a designation receipt as a
primary. So it restarts admitting nothing and never rejoins, though `CPC-011`
has a member at T cross in place. The maintainer ruled on 2026-12-03: probe,
then convert. As in Raft, a deposed leader lets the new leader's answer decide.

1. **Trigger.** A node whose store is a primary store and whose applied latest
   designation names another node is a deposed primary. At start, and at
   runtime once it applies that designation, it keeps its primary store, admits
   no write, releases no result, reports its frontier as today, and binds a
   member stream to the designee under its membership registration hold. A
   primary store the latest designation names still starts as its primary
   (ADR-0405 decision 6). A `Continue` of another node runs the same probe,
   then ADR-0353's existing conversion (ADR-0387 Amendment 2 item 6).
2. **Probe.** It reuses the existing follower open (`ReplicationPhase::Follower`
   with its hold) and member binding (ADR-0393 decision 8), naming its store's
   own lineage and tail; not `try_cross_fork_anchor`'s tail open, which cannot
   be answered `TRUNCATE_SUFFIX`. The designee classifies it as any member's
   (Amendment 5 decision 2, Amendment 8 decisions 1 and 2): at T, the anchor
   alone; below T, `BEHIND_FORK_ANCHOR`; above T, `TRUNCATE_SUFFIX` after its
   receipt, or `HISTORY_DIVERGED`; another incarnation, `FOREIGN_LINEAGE`; not
   ready, `UNAVAILABLE`, retried with bounded backoff. The node writes nothing
   to its store before the answer. A later designation of itself ends it.
3. **Convert at T.** One new durable transaction, demote across a `Fork`
   anchor, runs under the exclusive maintenance owner with the primary graph
   closed. After journal replay (recovery of committed transactions only) and
   inspection, one write transaction bound to the inspected roots checks that
   the anchor is `fork_anchor`'s canonical one and the store's tail is exactly
   T on its predecessor lineage, with no rewind (any record past T, even a
   source-only one, is decision 4's case); inlines history stubs; checks and
   applies the anchor's mutations; drops `HISTORY`, `SOURCE_HOLDS`, source-only
   meta and validated-prefix rows; and lands attached at `anchor.point` under
   the designee's lineage with its instance identity kept. After the commit it
   retires sidecars, sealed extents and promotion receipts idempotently, as
   `finalize_demoted_follower_post_commit_cleanup` does at next open. No record
   type is added. A crash leaves the untouched primary store, which probes
   again, or the attached follower. A golden fixture pins before and after.
4. **Below or above T.** Decision 3's rebuild on `BEHIND_FORK_ANCHOR`, and
   Amendment 8 decision 5's under its receipt on `TRUNCATE_SUFFIX`, now admit a
   primary store as the store they replace, reading its tail from its history
   roots. It is kept, serving no read, until the sibling validates.
5. **`HISTORY_DIVERGED` and `FOREIGN_LINEAGE`.** The node keeps its primary
   store and writes nothing. On `HISTORY_DIVERGED` it reopens with bounded
   backoff (Amendment 8 decision 5). `FOREIGN_LINEAGE` stays terminal
   (Amendment 5 decision 3): no later designee answers it otherwise.
6. **Runtime.** The follower start takes the lineage from the store's history
   roots and the hold from the control store, never from configuration. At
   runtime the host closes the primary graph and starts the follower runtime.
7. **Text.** The acceptance commit appends to SPEC `CPC-011`: "A primary whose
   applied latest designation names another node MUST admit no write and
   release no result, MUST write nothing to its store until the designee answers
   a follower open of its own lineage and tail under its membership hold, and
   MUST then re-attach as any member: at a `Fork` anchor's predecessor tail by
   converting its store in one durable transaction into a follower attached at
   the anchor with its instance identity kept, and otherwise by a rebuild under
   `CPC-029` or a truncation under `CPC-019`, replacing its primary store only
   after the sibling validates."
8. **Design tests.** Interface safety: no application, CLI, MCP, SDK,
   configuration or proto change. No caller or setting chooses to convert,
   rebuild or keep a store; the designee's answer decides and the store checks
   the anchor again. Scale: one open, then one transaction or bounded rebuild.
9. **Proofs**, real-daemon tests in `tests/replication_control_plane/`, each
   RED on the unpatched build first and tagged `CPC-011` (`CPC-019`, `CPC-029`
   where noted):
   - `a_deposed_primary_at_the_fork_point_crosses_in_place_without_a_bootstrap`:
     no bootstrap hold or rebuild intent, the same instance id, and its
     acknowledgement releases a write. RED: it never follows.
   - `a_deposed_primary_behind_the_fork_point_is_rebuilt` (`CPC-029`), and
     `a_deposed_primary_past_the_fork_point_truncates_under_its_receipt`
     (`CPC-019`): one receipt, and no suffix write survives.
   - `a_deposed_primary_conversion_killed_at_each_step_lands_on_one_store`:
     after replay, before and after the commit, and after retirement.
   - `a_replaced_dead_voter_lets_the_cluster_survive_a_second_primary_loss`.
10. **Package.** WP-984 implements this amendment within its allowed paths.

### Amendment 10: a deposed primary past its fork point by source-only frames converts after its receipt (accepted 2026-12-03)

WP-984 found at 349acaf0b that a deposed primary is usually above T: frames
that carry no mutation and advance neither frontier, such as hold, clean-close
and dirty-activation receipts, still take history sequences and hashes, and
decision 3 of Amendment 9 refuses any of them past T. The maintainer ruled on
2026-12-03: receipt, then convert. A frame past T that carries a mutation of
any kind, application or administration, is data; any other frame past T is
source-only.

1. **Stable tail.** Amendment 9 decision 2's "writes nothing" covers every
   history frame, the store's own lifecycle, hold, reclamation and checkpoint
   records included. At start the node recovers only committed transactions
   under the maintenance owner, as decision 3 does, and runs no primary open.
   At runtime it closes its primary graph without a clean-close record. Every
   probe therefore names the same tail.
2. **Receipt and answer unchanged.** The designee cannot read the node's
   frames. It classifies the open by Amendment 8 decisions 1 and 2, commits
   decision 3's receipt with `accepted_loss` false, and answers
   `TRUNCATE_SUFFIX`. Its quorum check is unchanged. No proto, record or
   field is added.
3. **The node decides.** On `TRUNCATE_SUFFIX` the node computes the receipt's
   key (Amendment 8 decision 5) and reads its own frames from T+1 to its tail.
   If every one is source-only, it writes the CRC intent naming the key and
   the in-place path. It then opens at T, a point of its own history, and is
   sent the anchor alone (Amendment 5 decision 2). Amendment 9 decision 3's
   transaction then runs and checks the frame at T against the anchor's fact,
   the tail against the range end, and that each frame in the range is
   source-only. It drops the range with the source-only population, keeps the
   state at T, and lands attached at the anchor with the same instance id. The
   node then removes the intent. The range carries no mutation to invert, so
   annex 4.6's U9 choice does not arise.
4. **Data past T.** If any frame in the range carries a mutation, the intent
   names the sibling path, and Amendment 8 decision 5's rebuild runs under the
   receipt, unchanged.
5. **Crashes.** Before the intent, the untouched primary store probes again at
   the same tail and finds the receipt idempotently, with no second receipt.
   With the intent, the node resumes: a primary store at the range end
   converts, and an attached follower at the anchor removes the intent and
   re-attaches. Nothing outside the range is removed, and until re-attachment
   the node serves no read and sends no acknowledgement.
6. **Text.** The acceptance commit appends to SPEC `CPC-011`: "From that
   designation until it re-attaches, such a primary MUST write no history
   frame of any kind." It appends to `CPC-019`: "A deposed primary answered
   `TRUNCATE_SUFFIX` MUST read the receipt's range from its own store. When no
   frame in it carries a mutation or advances a frontier, it MUST discard the
   range by `CPC-011`'s conversion at the anchor, in one durable transaction
   under an intent naming the receipt, keeping the state at the fork point and
   its instance identity. Otherwise it MUST rebuild under the receipt." In
   annex 4.6, step (4) gains "A deposed primary's range of source-only frames
   is discarded by that conversion instead (ADR-0410 Amendment 10)."
   `CPC-018` is unchanged: this is a suffix truncation after its receipt,
   which it already admits, and no state is restored, wiped or rewound.
7. **Design tests.** Interface safety: no application, CLI, MCP, SDK,
   configuration or proto change; no caller chooses conversion or rebuild, the
   node's own frames decide under the designee's receipt and the transaction
   checks them again. Scale: one scan of the range, stopping at the first data
   frame, then one open and one transaction instead of a full bootstrap.
8. **Proofs**, in `tests/replication_control_plane/`, RED first, tagged
   `CPC-011` and `CPC-019`:
   - `a_deposed_primary_past_the_fork_point_by_source_only_frames_converts_in_place`:
     the primary stops cleanly after both followers apply its last write, so
     its clean-close receipt is past T. One receipt, no bootstrap hold or
     rebuild intent, the same instance id, and its acknowledgement releases a
     write. RED: `FOREIGN_LINEAGE`.
   - Amendment 9's `a_deposed_primary_past_the_fork_point_truncates_under_its_receipt`,
     with an unreleased write past T, also asserts a rebuild under one receipt.
   - `a_source_only_suffix_conversion_killed_at_each_step_lands_on_one_store`:
     kills after the receipt, the intent, the anchor, before and after the
     commit, and after the intent's removal leave one receipt and one store.
   - Storage golden `a_deposed_primary_store_converts_over_a_source_only_suffix`,
     with a hold receipt past T; a data frame in the range, or a tail other
     than the range end, is refused with the store unchanged.
9. **Package.** WP-984 implements this amendment within its allowed paths.

### Amendment 11: the `Fork` conversion keeps replicated authoritative state (accepted 2026-12-03)

The `Fork` conversion of Amendment 9 decision 3 and Amendment 10 decision 3
keeps every `ReplicatedAuthoritative` row, the `VALIDATED_PREFIX_ENTITY_HEADS`
table and the validated-prefix checkpoint meta row among them, since the
designee holds identical rows at T, and drops only source-only state:
`HISTORY`, `SOURCE_HOLDS`, `SourceOnly` meta, primary admission and the
clean-close lifecycle row. The ADR-0353 switchover demotion is unchanged, and
no SPEC text names the validated-prefix rows, so SPEC is unchanged.

### Amendment 12: a permission survives its primary's restart, and a follower answers `FOLLOWER_MODE` (accepted 2026-12-04)

WP-984 found two conflicts in Amendment 8 decision 10 while proving it over
real daemons.

First, a kill of the designated primary always ends its term. Whether it
leads again directly or through a transfer, it is designated by a `Continue`.
That steps the store's epoch (ADR-0403 decision 3), and ADR-0387 Amendment 4
item 2 requires every entry to name the row's own epoch. Read with decision
10.2 ("a later designation moves the store's epoch past the one it
records"), every restart lapses every permission. Decision 10.5 and the
second proof in 10.8 require the opposite: a permission survives the
primary's kill, a new request is refused `IN_PROGRESS`, and one permission
and one receipt suffice.

Second, decision 10.1 and the third proof in 10.8 have a member that does not
lead answer `NOT_LEADER`. ADR-0387 Amendment 3 item 6 has a follower's
service answer `FOLLOWER_MODE` for every arm but `promote` before
authorization. A follower hosts no primary store, so it cannot audit an
operator's call.

1. **Continue keeps the permissions.** A `Continue` epoch step of the same
   primary writes `Active` at the successor lineage with every outstanding
   entry, each re-stamped to the new epoch, in the step's own transaction.
   The permission record keeps the epoch it was granted at. Decision 10.2's
   "a later designation" reads "a later `Fork` designation": a `Fork` mints
   a new incarnation, and its designee's store has its own `Active` row with
   no entries. Lapse on consumption and on leaving the membership is
   unchanged.
2. **Follower answer.** A member whose service is a follower answers
   `FOLLOWER_MODE`, as for every arm but `promote` (ADR-0387 Amendment 3 item
   6). `NOT_LEADER` is answered by a node whose service is a primary but that
   does not lead, or does not lead at its own applied designation. The third
   proof asserts `FOLLOWER_MODE` on a follower and `AUTHORIZATION_DENIED` for
   an application principal on the primary.
3. **Design tests.** Interface safety: no arm, field or refusal is added; an
   operator's committed permission no longer disappears silently on a
   primary restart. Scale: the step rewrites one row of at most
   `MAX_CLUSTER_MEMBERS` entries, already bounded by the row's limit.
4. **Package.** WP-984 implements this amendment within its allowed paths.

### Amendment 13: a switchover lapses the former primary's permissions, and a replay re-permits (accepted 2026-12-04)

WP-984's final review found on 2026-12-04 that Amendment 12 item 1 cannot be
met across a switchover. It keeps outstanding permissions on every
`Continue` and lapses them only on a `Fork`. A switchover target X continues
by a `Continue`, but the entries live in P's source-only admission row
(ADR-0387 Amendment 4 item 2), which X never receives; P's `handed_off`
state holds none. X could re-derive them only by scanning every
replicated permission record and receipt since the incarnation began, since
a `Continue` carries entries forward from earlier epochs: a scan bounded by
the history's length, not by the members limit. Today X promotes with no
entries, and a replay of the permission's `request_id` on X finds the
replicated record and answers success for a permission that does not
exist.

1. **Lapse.** Decision 10.2's "a later designation" reads "a later `Fork`
   designation, or a `Continue` of another node". A switchover target's
   lossless promotion writes `Active` with no entries, as a `Fork` designee's
   does. The permission and receipt records are unchanged.
2. **Replay.** A `follower rebootstrap` replayed under a `request_id` whose
   record names the same node answers that record only while the store's
   `Active` row holds the entry, or a suffix receipt at or after the record
   consumed it. Otherwise the permission lapsed unconsumed, and the replay
   commits a new permission record for that node, under the same
   `request_id`, at the store's epoch, as decision 10.1 does; the operator's
   retry re-permits. A record naming another node is refused (ADR-0387
   Amendment 6 item 3).
3. **Text.** `docs/operations/CLUSTER-ADMINISTRATION.md` states that a
   switchover lapses outstanding permissions and that retrying the
   rebootstrap request re-permits.
4. **Design tests.** Interface safety: no surface changes; no answer reports
   a permission that does not exist. Scale: the replay reads one row and at
   most the receipts after one record, already in the scan decision 10.5's
   replay makes.
5. **Proof**, a real-daemon test in `tests/replication_control_plane/`, RED
   first, tagged `CPC-029`:
   `a_permission_lapses_at_a_switchover_and_its_replay_re_permits_on_the_target`.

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
