# Contract cutover quorum pending requirements

Annex to proposed ADR-0380. The text of this page at the revision the
maintainer accepts is part of that record. Until then the `CQA` identifiers
below are pending: they are not in `SPEC.md`, in the record's `requirements`
or in any package's `requirements`. The record keeps no deferred obligation,
because no proof exists before building; each proof is instead a requirement
owned by the package that builds it, and that package cannot close without a
`req:` tag on a public-boundary test (`tests/**`, `crates/*/tests/**`) or a
script wired into `./scripts/ci-all` (`docs/CONTRIBUTING.md`, "Obligations and
requirement tags"). Each entry names, after its owner, the test or script the
record planned as its proof; the name is guidance for the package, not part of
the requirement. The prefix `CQA` occurs nowhere in `SPEC.md`.

## Acceptance-commit mechanics

ADR-0384 and ADR-0387 are accepted before ADR-0380, which requires
ADR-0387 and edits SPEC passages both of them replace. The ADR-0380
acceptance commit touches only `adr/**`, `work_packages.yaml` and `SPEC.md`,
and does all of the following together:

1. Sets ADR-0380 `status: accepted`, `accepted:` and `acceptance:`, adds
   `CQA-001` to `CQA-017` to its `requirements`, and regenerates the index.
2. Adds a subsection `### Contract cutover at follower quorum (ADR-0380)` at
   the end of SPEC section 4.8, after any subsection an earlier acceptance
   appended there, holding section 1's requirements and taking only the text
   after the colon (the parenthesised owner and planned proof are not copied;
   `check-named-artifacts` would read a named script there as missing), and the
   row `` | `CQA-*` | Contract cutover activation at follower quorum | `` after
   the `MIG-*` row of Appendix E, without which `check-requirement-coverage`
   treats the identifiers as unknown.
3. Applies section 2 verbatim (decision 22), after ADR-0384's and
   ADR-0387's SPEC edits are already in `SPEC.md`, in this order: (a)
   `MIG-022`'s final sentence; (b) `MIG-023` whole; (c) the append to
   `REP-005` as ADR-0387 replaces it; (d) the append to `REP-006` as ADR-0387
   replaces it; (e) the append to `REP-010` as ADR-0384 replaces it. Existing
   `req:` tags on replaced text stay; the packages that change the behaviour
   (WP-958, WP-959, WP-960) re-check them.
4. Adds each identifier to its owning package's `requirements`.

`./scripts/check-adr-obligations` then passes because the record declares no
obligation, and `./scripts/check-requirement-coverage` passes because every new
identifier is claimed by an open package. A later commit marks this page
superseded by `SPEC.md`.

## 1. Requirements

- `CQA-001` (WP-953; `a_composed_and_withdrawn_cutover_leaves_the_stage_ready_and_commit_applies_the_same_bytes`):
  At the storage boundary, composing a cutover any number of times MUST leave
  the stage logically unchanged and ready, and commit MUST clear the journal
  row and apply the composed bytes in one transaction on a source stage and on
  a follower stage, reaching the same history position.
- `CQA-002` (WP-953; `cutover_proposal_encodings_match_their_frozen_vectors`):
  Receipt format 2 with its proposal sidecar and audit intents, the prepared
  marker, the stage format sidecar, sync event format 2 and the held-cutover
  fence evidence MUST decode their frozen vectors and refuse the previous
  revisions where ADR-0380 states.
- `CQA-003` (WP-958; `no_client_on_primary_or_follower_observes_the_successor_before_the_quorum_has_prepared_it`):
  Under quorum acknowledgement a request to the primary or to any follower
  (active contract, contract version, command, resource and MCP discovery,
  application catalog, any read or write) MUST NOT be answered under the
  successor before the activation threshold of followers has durably prepared the
  cutover.
- `CQA-004` (WP-958; `reads_and_parked_writes_cross_the_two_phase_cutover_and_rebind`):
  Continuous reads, read-only commands, idempotency inspection and audited
  administrative reads MUST see zero failed requests from before Prepare to
  after activation; continuous Group-durability quorum writes and
  event-consumer acknowledgements MUST park and complete on the generation
  that survives, failing only on a client deadline or the waiter cap; and the
  saga, outbox, retention and columnar workers MUST be held and resume without
  a restart.
- `CQA-005` (WP-958; `a_withdrawn_proposal_keeps_every_stage_and_a_later_proposal_cuts_over`):
  A proposal not prepared by its deadline MUST be withdrawn with zero failed
  requests and every stage kept without a new snapshot; the withdrawal MUST be
  a replicated record committed before the receipt leaves the proposed phase
  and before the gate releases; every marker MUST be removed by the first
  replicated transaction after P whatever its kind; a primary killed while
  proposed MUST restart past P with control-only transactions and still
  withdraw; the operation MUST return to catching up and a later proposal MUST
  cut over at a later position; an operator abort MUST discard; and pause and
  abort MUST report success only when the quorum holds them.
- `CQA-006` (WP-958; `audits_admitted_during_a_proposal_are_committed_exactly_once_after_it`):
  An audited operation whose answer waits for the quorum today MUST NOT be
  answered during the freeze; every stream-open and stream-terminal audit
  admitted during it MUST be synced before the answer and MUST appear exactly
  once in the changelog after the freeze, on either generation and after a
  kill in Proposed or Activating; an audit MUST NOT reach the coordinator
  during the freeze, and authoritative readiness MUST never fail because of it.
- `CQA-007` (WP-958; `status_pause_and_abort_answer_while_a_proposed_cutover_waits`):
  While a proposal waits, status MUST report the attempt and the ready and
  prepared counts, and pause, resume, abort and primary fence MUST answer
  without parking.
- `CQA-008` (WP-958; `a_primary_killed_at_each_proposal_edge_converges_to_withdrawn_or_activated`):
  A primary killed before the proposal, while proposed, after the durable
  activating phase and before its rename, and after the rename MUST converge
  to withdrawn-on-predecessor with the stage kept, or to the activated
  successor.
- `CQA-009` (WP-958; `scripts/check-cutover-write-park-evidence`): The
  readiness lag bounds, the swap budget and the resulting proposal deadline
  MUST be the values measured on the C3D bench profile and recorded with their
  evidence in ADR-0380 before the owning package closes.
- `CQA-010` (WP-959; `a_follower_killed_at_each_prepare_edge_keeps_its_stage_and_converges`):
  A follower killed before the marker, after the marker, after the held notice
  and before the stage commit, after the stage commit and before its rename,
  and after the rename MUST keep a valid stage and reach prepared or swapped;
  a follower whose stage cannot apply the composed bytes MUST refuse with a
  typed finding, leave readiness and degrade health, and MUST NOT cause
  repeated withdrawals.
- `CQA-011` (WP-959; `dead_readiness_and_withdrawn_markers_never_admit_or_revive_a_cutover`):
  A ready follower that dies on an idle database MUST stop counting within the
  stated lifetime, a learner or a report under another epoch MUST never count,
  and a marker for a withdrawn, paused or aborted proposal MUST never outrank
  the withdrawal in a designation once the withdrawal is quorum-held.
- `CQA-012` (WP-959; `failover_at_each_cutover_phase_and_double_failover_preserve_the_observed_contract`):
  Designation after a primary failure under an ADR-0387 control plane,
  lossless switchover and deposed-primary re-attachment at each phase MUST
  yield exactly the acknowledged state; a node at the cutover MUST answer
  nothing until the cutover is known held, including after a kill between its
  rename and its promotion; a node elected while prepared MUST promote with
  its tail at the cutover and serve as soon as its own epoch holds it, which
  after a single failure needs no follower backfill; a node left at an unheld
  cutover the cluster abandoned MUST report a typed finding and be
  re-bootstrapped; and a double failover MUST lose nothing a client observed.
- `CQA-013` (WP-959; `an_accepted_loss_promotion_refuses_to_drop_a_held_cutover_without_the_named_flag`):
  An accepted-loss promotion that would drop a quorum-held cutover MUST be
  refused without the flag naming that operation, and with it the receipt,
  audit record and log MUST report the dropped cutover.
- `CQA-014` (WP-959; `a_membership_change_or_designation_racing_each_cutover_phase_keeps_the_held_cutover`):
  A voter add, removal or replacement and a designation (failover, `Continue`
  re-designation, transfer) issued at each proposal phase MUST neither
  activate an unheld cutover nor lose a held one; a membership command MUST
  withdraw a proposed attempt or wait for an activating one; and a policy
  change MUST leave the attempt's K unchanged.
- `CQA-015` (WP-959; `cutover_without_a_control_plane_and_under_local_acknowledgement`):
  Without a control plane under quorum acknowledgement the same activation
  rule MUST hold against direct-fence promotion and lossless switchover; with local acknowledgement or no replication the cutover MUST
  have no proposal wait.
- `CQA-016` (WP-960; `upgrade_refuses_old_peers_and_in_flight_migrations_and_keeps_quiescent_data`):
  A binary on either side of the ADR-0380 replication protocol revision MUST
  refuse the other at the stream handshake with a typed outcome and no stall;
  the new binary MUST refuse a store with an old-format receipt in an
  in-flight phase before any format mutation, with a typed error and an
  offline abort that the new binary performs, MUST discard an old follower
  stage and MUST complete an old published cutover; and an offline upgrade
  (every node stopped, no migration in flight, binaries replaced, nodes
  started) MUST preserve data and contract.
- `CQA-017` (WP-955; `an_offline_apply_serves_the_successor_only_after_the_quorum_holds_it`):
  An offline apply under quorum acknowledgement MUST admit no application
  request under the successor until the required followers hold the cutover.

## 2. SPEC text (decision 22)

Each passage is installed verbatim by step 3 of the mechanics above.

**(a) `MIG-022`.** Replace the sentence beginning `Final `CuttingOver` MUST
park incoming requests` and ending `release parked requests into `v2`.` with:

Final `CuttingOver` MUST hold writes while reads continue on `v1`, behind the
bounded `CutoverHoldGate` (at most 4,096 waiters, the park ceiling before
retryable `StorageUnavailable`), propose one `ContractMigrationCutover`, and
swap the generation only after the followers required by `MIG-023` have
durably prepared it; a proposal that is not prepared in time MUST be withdrawn
with every stage retained and proposed again; and the primary MUST release
parked requests into the generation that survives.

**(b) `MIG-023`.** Replace the whole requirement with:

`MIG-023` Primary `Changelog V3` MUST emit `OnlineMigrationPrepareV1` (binding
`MigrationBundleV1` and `anchor_seq`), `ContractMigrationCutoverV1`, and
`OnlineMigrationAbortV1` so attached followers stage the deterministic
migration in parallel without manual follower rebuilds. A follower whose stage
has replayed every receipt through its acknowledged position MUST report
readiness, and readiness MUST NOT count as holding a cutover. Under quorum
acknowledgement the primary MUST propose the cutover bound to the exact
predecessor tail P only when enough followers are ready; a caught-up follower
MUST trial-apply it and durably write a prepared marker before reporting it
prepared, and a marker is not an acknowledgement. The cutover is held when,
in every counting set, the lesser of K + 1 and the set's size have prepared or
applied it, each reporting under the primary's epoch; a node at the cutover
that becomes primary knows it is held once the lesser of K and the set's size
have prepared or applied it under its own epoch; K is the acknowledgement
count of the primary's epoch, and the counting sets are, under an ADR-0387
control plane, each voter configuration in effect without the primary and
excluding learners, and otherwise the registered followers. The primary MUST
activate the cutover only once it is held, and then notify its followers; a
prepared follower MUST commit the cutover from its marker on that notice only
while its persisted vote maps to the marker's epoch, and otherwise only in its
own drain as designee (`REP-005`) or as a frame streamed by a later designee.
A node MUST NOT answer an application request under the successor before it
knows the cutover is held. A proposal not held by its deadline, or refused,
paused or aborted, MUST, while its primary still admits under the proposing
epoch, be withdrawn by a replicated record committed before the receipt
leaves the proposed phase and before parked requests are released (on the
live path, the primary's next transaction after P); a designation that ends
that primary's admission ends the attempt without withdrawal. Every stage MUST
be kept, and a follower MUST delete its marker when it applies any transaction
after P other than the cutover. Under local acknowledgement or without
replication the cutover is held at once.

**(c) `REP-005`, as ADR-0387 replaces it.** Append:

A node whose store contains a contract cutover it does not know to be held
MUST answer no application request until it learns that the cutover is held.
Under an ADR-0387 control plane a designee whose frontier report ranks
prepared for a cutover MUST commit it from its marker or, for the proposing
primary, its proposal sidecar before its designation is appended, and, in a
quorum epoch, a node whose store holds a cutover still marked prepared (its
marker, or the proposing primary's `Proposed` or `Activating` receipt) that
the designee's lineage lacks MUST report `unheld_cutover_abandoned` and MUST
NOT serve until ADR-0387 decision 10's truncation re-attaches it. Direct
primary fence evidence is `PrimaryFenceSourceEvidenceV2`, which replaces `PrimaryFenceSourceEvidenceV1` above and adds the
fenced primary's latest held cutover. Without a control plane, a promotion
whose target has neither applied nor prepared that cutover MUST be refused
with `HELD_CUTOVER_LOSS_NOT_ACCEPTED` unless the request names that operation
as accepted loss, and the promotion receipt, audit record and log MUST then
record the dropped cutover.

**(d) `REP-006`, as ADR-0387 replaces it.** Append:

Under quorum acknowledgement a contract cutover MUST NOT be activated until it
is held under `MIG-023`; prepared markers count toward that threshold and are
not acknowledgements under this rule.

**(e) `REP-010`, as ADR-0384 replaces it.** Append:

A release that changes the replication protocol revision MUST be refused at
the stream handshake by both sides with a typed outcome until both run it, and
a contract migration MUST NOT be in flight across it.
