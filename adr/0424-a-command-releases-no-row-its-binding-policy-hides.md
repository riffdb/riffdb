---
adr: "0424"
title: A Command Releases No Row Its Binding Policy Hides
status: accepted
tier: guarantee
date: 2026-12-04
accepted: "2026-12-04"
acceptance: 'maintainer, in session, 2026-12-04: exact text accepted as it stands at ae6bb8f48, with occupancy accepted as the bounded inference for commands (decision 7); Amendment 1 accepted in session, 2026-12-05, exact text as it stands at 571895651; Amendment 2 accepted in session, 2026-12-05, exact text as it stands at b53d97e26; Amendment 3 accepted in session, 2026-12-05, exact text as it stands at 15b0bfd07; Amendment 4 accepted in session, 2026-12-05, exact text as it stands at f71dbd541; Amendment 5 accepted in session, 2026-12-05, exact text as it stands at 4c234b6bd; Amendment 6 accepted in session, 2026-12-05, exact text as it stands at 4dcea8cc1; Amendment 7 accepted in session, 2026-12-05, exact text as it stands at 6e9b2e0cd; Amendment 8 accepted in session, 2026-12-07, exact text as it stands at 48d262332 ("I accept the amendment")'
requires: [ADR-0111, ADR-0153, ADR-0003, ADR-0005, ADR-0026, ADR-0059]
amends:
  - ADR-0111 "Writes prove current-row and successor-row authority", by making the transaction-current verifier also prove the authority under which each present protected row was observed, and by answering a row that authority hides with its binding's declared absence outcome (decisions 1 to 4).
supersedes: []
requirements: [RAP-007, RAP-008, RAP-011]
packages: [WP-1022]
obligations:
  - id: OBL-0424-1
    package: WP-1022
    proof: a_read_only_command_does_not_return_a_row_its_read_policy_hides
    says: 'The RED test at 7beb51d4e, un-ignored and narrowed to the decision 2 answer: a real riffdbd returns Missing with no field of the hidden row.'
  - id: OBL-0424-2
    package: WP-1022
    proof: a_mutating_command_does_not_return_a_row_its_read_policy_hides
    says: 'The second RED test, un-ignored and narrowed: Missing is returned and persisted, no Marker row exists, and a retry under the same key replays Missing.'
  - id: OBL-0424-3
    package: WP-1022
    proof: a_rejection_after_a_hidden_mutate_row_answers_as_absence
    says: 'A require clause that rejects after a mutate binding of a hidden row, with the row''s field in its outcome, answers with the binding''s absence outcome instead, and an owner gets the rejection.'
  - id: OBL-0424-4
    package: WP-1022
    proof: a_hidden_row_and_an_absent_row_answer_identically
    says: 'For read, mutate and delete bindings, and an arithmetic fault after the binding, a hidden key and a missing key give byte-identical outcomes and replays, a readable row the principal may not update is refused AuthorizationDenied; an init_or_mutate binding of a hidden key is refused AuthorizationDenied with nothing persisted.'
  - id: OBL-0424-5
    package: WP-1022
    proof: a_visibility_change_before_commit_reevaluates_the_command
    says: 'With a test-fixtures hook held between evaluation and commit, a relationship row that makes a hidden row visible (and the reverse) causes one rollback and reevaluation, and the answer matches the commit-time visibility.'
  - id: OBL-0424-6
    package: WP-1022
    proof: command_row_policy_agrees_across_grpc_mcp_cli_and_driver
    says: 'In tests/public_guarantees, the OBL-0424-1 to 3 fixtures give the same answer through gRPC, the MCP command tool, the CLI and the SDK driver.'
  - id: OBL-0424-7
    package: WP-1022
    proof: another_principal_cannot_obtain_a_stored_outcome_holding_a_protected_row
    says: 'The owner commits an outcome carrying its row; the outsider reusing the same idempotency key executes fresh and gets Missing, and its outcome lookup with the owner''s key material finds nothing.'
  - id: OBL-0424-8
    package: WP-1022
    proof: a_capability_without_the_binding_operation_is_refused_before_any_read
    says: 'A capability whose row-policy grant lacks an operation a binding needs, or has no grant, is refused AuthorizationDenied whether the row is present, hidden or missing, and a revoked capability is refused the same way.'
  - id: OBL-0424-9
    package: WP-1022
    proof: a_hidden_read_row_answers_absent_whatever_its_size
    says: 'Amendment 1: a read binding of a hidden 1 MB row beside sixteen visible 1 MB rows answers the missing-key outcome, while the same command over a visible 1 MB row answers ResourceLimit.'
  - id: OBL-0424-10
    package: WP-1022
    proof: a_hidden_delete_row_answers_absent_whatever_its_cascade_holds
    says: 'Amendment 1 (as amended by Amendment 8): a delete binding of a hidden cascade parent whose children, with the command''s visible reads, exceed the read-state bound answers the missing-key outcome, while the same delete over the visible parent answers ResourceLimit.'
  - id: OBL-0424-11
    package: WP-1022
    proof: a_hidden_occupied_create_row_answers_its_duplicate_outcome_whatever_its_size
    says: 'Amendment 2: a create over a hidden 1 MB row beside sixteen visible 1 MB reads answers the duplicate outcome, as it does over a small row.'
  - id: OBL-0424-12
    package: WP-1022
    proof: hidden_cascade_children_never_change_a_visible_delete_answer
    says: 'Amendment 2: a visible parent whose hidden children, with the command''s visible reads, exceed the read-state bound answers as it does with small hidden children.'
  - id: OBL-0424-13
    package: WP-1022
    proof: a_hidden_child_the_principal_may_not_delete_answers_the_cascade_refusal
    says: 'Amendment 4: a parent whose hidden child the principal may not delete answers the cascade refusal and writes nothing, never AuthorizationDenied, and a hidden child it may delete is deleted with its parent.'
  - id: OBL-0424-14
    package: WP-1022
    proof: hidden_cascade_children_never_tip_the_read_state_bound
    says: 'Amendment 5: cascade discovery and hidden cascade predecessors are charged outside the read-state bound, so a visible delete padded to the bound gives the same answer with 0, 1 and 12 hidden children.'
  - id: OBL-0424-15
    package: WP-1022
    proof: hidden_cascade_children_never_tip_a_count_bound
    says: 'Amendment 6: a cascade reserves its declared maximum against the count bounds, so a visible delete padded to the largest read-target count, and to the largest index-delta count, that still deletes with no hidden child gives the same answer with 0, 1 and 12 hidden children, and one more refuses all three with ResourceLimit.'
  - id: OBL-0424-16
    package: WP-1022
    proof: hidden_cascade_children_never_tip_the_write_bound
    says: 'Amendment 7: a held hidden child''s prior image is charged in no write bound and each cascade relationship reserves maximum + 1 key-only deletes, so a visible delete padded to the largest write that still deletes with no hidden child gives the same answer with 1 and 12 hidden children of 1-byte and large bodies, and one more byte answers ResourceLimit for each.'
  - id: OBL-0424-17
    package: WP-1022
    proof: hidden_cascade_vector_evidence_never_tips_a_bound
    says: 'Amendment 7: a held hidden child''s evidence delete transition and evidence read targets are charged in no bound and each relationship reserves its maximum + 1 times its vector productions, so at the write margin and at the evidence read-target margin hidden children with and without evidence give the same answer as none.'
review_triggers:
  - A runtime evaluation, outcome, event, execution failure or diagnostic of a command can depend on a protected row before decision 1 has authorized its observation.
  - A hidden row is answered other than by its binding's declared absence outcome, or, for an initialized binding or a root-validation read, other than by AuthorizationDenied with nothing persisted.
  - A changed visibility decision at commit is answered other than by rollback and reevaluation, or observation authority acquires a conflict capability, adds a read-set entry, or changes commit order.
  - The read-only lane releases an outcome without the same-view capability match and decision 1 evaluation.
  - A replay, outcome lookup or provenance read can return a stored outcome, or name a hidden row, to a principal other than the command's owner.
  - Any request field, CLI flag, MCP argument, SDK option or contract construct can skip, narrow, defer or choose the answer of observation authority.
struck_obligations:
  359d7bce346cb4b67e89834d35c7634dcb89111279226010fb07b386af6ea7e6: "Applied to SPEC RAP-007 and RAP-011 in the acceptance commit, so no package work remains."
---
# ADR-0424: A Command Releases No Row Its Binding Policy Hides

## Context

The RED tests at 7beb51d4e (`tests/grpc/p1_riffdbd_restart.rs`) give `Document` the row policy
`allow read when owner_id == principal.id`. An outsider whose capability holds that grant with
Read and the command permission invokes `PeekDocument` (`read Document(...) as doc else Missing {}`,
read-only) or `MarkDocumentSeen` (the same read, then `create Marker`). Through a real riffdbd both
succeed and return the owner's whole row, `secret` included. RAP-007 requires that "Unauthorized
rows MUST have indistinguishable absence and MUST NOT affect released count, rank, page identity,
cursor, aggregate, output, diagnostic, or observable work class"; RAP-011 requires every command
to "use the same policy proof and transaction-current verifier"; ADR-0153 decision 4 says a
denial "releases no outcome, predecessor value, existence bit, index statistic, or partial
mutation"; ADR-0111 says "Unauthorized rows have indistinguishable absence" and "Commands declare
whether their row policy protects `create`, `read-current`, `update`, `delete`".

`command_policy_transitions` (`riffdb-commit/src/command_validation.rs`) builds transitions only
from mutations, the indexed-selection row (Update over current), IR v18 `observe_or_initialize`
no-effect paths and cascade failures. It never evaluates `RowPolicyOperationV1::Read`, and it
evaluates nothing for a present row that produces no mutation. The read-only lane
(`ReadOnlyExecutionPreparation`, `read_only_execution.rs`) carries no row-policy context at all.
Role compilation (`riffdb-query-module/src/application_role.rs`) requires each binding mode's
operations, but nothing enforces them per row. Reading the code confirms the suspected zero-mutation
case: a `require ... else` rejection after a `mutate`, `delete` or `init_or_mutate` binding of a
protected row runs no policy, and its outcome may carry the row's fields (fixtures such as
`OutOfStock { available: inv.available }` do) while differing from the binding's absence outcome.
An arithmetic fault after such a binding is persisted the same way, and a capability with no
row-policy grant (`row_policy() == None`) reads protected rows unchecked.

## Decision

1. **Observation authority.** Before the runtime evaluates a command, every present observation
   of a protected entity is authorized by its binding's operation class, the operations role
   compilation already derives: a `read` binding by Read over the current row; `mutate`,
   `init_or_mutate` and `observe_or_initialize` by Update with the current row as both current and
   successor, the shape indexed selection and the no-effect path already use; `delete` by Delete
   over the current row. This covers unary, collection element-local, decision-arm and dependent
   bindings in every command: mutating, read-only, bulk, saga step, reimport and contextual
   reaction. A root-validation read whose plan lists accessed fields is authorized by Read over the
   root, and role compilation adds Read for such a protected root. A mutate binding is not gated by
   Read: policies may grant update more widely than read (the row-policy-conformance fixture's
   `DocumentAccess` lets an owner update a private document it cannot read), and ADR-0111's
   verifier proves update authority over the current row.
2. **A hidden row is absent.** A `read`, `mutate` or `delete` observation whose authority denies is
   given to the runtime as absent: the binding's declared `else` outcome is taken exactly as for a
   missing key, and no later binding, requirement, expression, event, execution failure or outcome
   can see the row. This is RAP-007's indistinguishable absence, the answer queries already give.
   A `mutate` or `delete` row denied by its operation but allowed by the principal's Read over the
   same row is not hidden: the command is refused with `AuthorizationDenied`, as today.
   `riffdb-commit` applies the mask to the materialized snapshot; the runtime stays policy-free, and
   every evaluation of the attempt, including `sealed_decision_evaluation_is_exact`, uses the same
   masked snapshot. A binding with no `else`: the grammar gives every read, mutate, create and
   delete binding one, and `BindingPlan::failure` is `None` exactly for `init_or_mutate` and
   `observe_or_initialize`. Their absent path would create over an occupied key, so a hidden
   present row refuses the whole command with `AuthorizationDenied`, persisting nothing, as
   ADR-0153 decision 4 says of a denial. A denied root-validation read is refused the same way; a
   child's presence already implies its root, so the refusal adds no existence bit.
3. **Coverage before reading.** A command whose plan binds a protected entity is refused with
   `AuthorizationDenied`, before any snapshot read, unless its capability's row-policy grant names
   that entity's policy with every operation decision 1 needs. Absent, hidden and present rows
   therefore never diverge on a missing grant.
4. **The verifier re-proves each decision.** Inside the authoritative write transaction,
   `recheck_row_policy` re-evaluates every decision 1 and 2 decision over the transaction-current
   row and relationship evidence, beside the existing mutation, selection, no-effect and cascade
   transitions. A decision that differs from the snapshot's is a dependency change: the candidate
   rolls back and the command reevaluates under the existing bounded retry (ADR-0003); it is never a
   denial and never a release. The current capability record is read and matched whenever the plan
   binds a protected entity, whether its rows are present, absent or hidden. The execution-failure
   path runs the same check, generalizing `check_fault` beyond indexed selection, before an
   arithmetic, resource-limit or unique-conflict failure is persisted.
5. **Read-only lane.** `ReadOnlyExecutionPreparation` resolves
   `resolve_authorized_command_row_policy_context` from its authorization and bundle, as the
   mutating preparation does, and applies decision 3. Its snapshot port reads the stored capability
   record and the policy's relationship evidence (the existing `TransactionCurrentPolicyRequestV1`
   shape) in the same read view as the rows, as protected queries do (ADR-0111 Amendment 1).
   Decisions 1 and 2 apply to that snapshot before execution, and a capability that does not match
   refuses with `AuthorizationDenied`. Nothing is released before both pass (RAP-008). The one
   view is the proof; the lane keeps no read set and no retry.
6. **Ordering, conflicts and determinism.** A policy decision is a deterministic function of the
   row, the principal facts bound to the capability revision and relationship evidence (RAP-002,
   RAP-005). Conflict keys stay derived from inputs before any read (DSL-003), no capability is
   added or acquired, and commit order and conflict ownership do not change. The read set does not
   grow: a masked observation keeps the real dependency the snapshot saw (version or absence), so a
   later change to the row revalidates as today. Relationship evidence stays outside the read set
   and is re-read in the write transaction, as for mutation transitions today. Decision 4's retry
   is the only change to read validation; the human review of this record is the review AGENTS.md
   requires for it. The runtime result stays a function of input, masked snapshot and context.
7. **What a command may still infer.** The accepted bounded inference for commands under RAP-007
   is occupancy only: a create binding's duplicate outcome, decision 2's refusal of an initialized
   binding, a unique conflict, a delete-restrict outcome and a cascade refusal can show that a key,
   unique value or reference exists. None releases a field value, version or count of hidden rows.
   Indexed selection keeps its Update transition over the selected row; filtering candidates before
   selection (RAP-006) is outside this record.
8. **Replay, provenance and audit.** Idempotency identity includes the principal (ADR-0005;
   `matches_scope` compares `principal_id`), and outcome recovery looks up only the caller's
   identity and releases a stored outcome only to its stored owner (ADR-0026). Another principal
   reusing a key therefore executes fresh under its own policy and can never replay the first
   principal's outcome. A replay to the same principal
   returns the persisted outcome after current command authorization without re-reading rows
   (ADR-0153 decision 3): it is that principal's own outcome, authorized at its commit. A masked
   outcome is persisted and replayed like any business outcome. Provenance lists only mutated
   entities, so a masked row never appears; audit records the released outcome and gains no field.
9. **SPEC.** WP-1022 appends to `RAP-007`: "A command binding whose operation policy hides the row
   it names MUST take the binding's declared absence outcome exactly as for a missing row; a binding
   with no absence outcome MUST refuse the command with nothing persisted. Occupancy disclosed by
   create, initialize, unique, delete-restrict, and cascade checks is the accepted bounded
   inference for commands, and no command discloses a hidden row's field values, version, or count."
   It appends to `RAP-011`: "Every present protected row a command observes, on success, rejection,
   execution-failure, and read-only paths alike, MUST be authorized by its binding's operation
   policy before evaluation and re-proven by the transaction-current verifier before an outcome is
   persisted or released."

### Amendment 1: hidden rows are decided in the read view (accepted 2026-12-05)

Decision 2 masks a hidden row after the snapshot is read, but the storage read charges every present
observation against the 16 MiB command read-state limit, and reads a `delete` binding's delete
ranges and cascade predecessors, before decision 1 runs. WP-1022 reproduced both: a hidden ~1 MB
`read` row beside sixteen visible ones, and a hidden cascade parent whose children sit under the
compiler's graph bound, each answer `ResourceLimit` where a missing key answers its `else` outcome,
disclosing existence and size.

1. **Decide in the read view.** Decision 1 runs inside the read view that reads the row: the
   writer-private transaction, the published lane's committed view, or the read-only lane's one view
   (decision 5). After reading a present protected binding or root-validation row, the read reads
   the stored capability and that row's relationship evidence in the same view and takes the
   decision before it charges the row or reads anything derived from it.
2. **Charged as absent.** A hidden observation enters the snapshot as absent and is charged exactly
   the bytes an absent observation of the same target is charged. Its real version dependency is
   retained for validation (decision 6) outside the charge, so no answer depends on a hidden row's
   size or existence.
3. **No dependent reads.** A hidden `delete` binding's delete ranges are answered empty and its
   cascade predecessors are neither read nor charged, as for a missing key. A hidden binding's read
   set is therefore its own dependency alone. Beside decision 4's retry this is the only change to
   read validation, and the review of this amendment is the review AGENTS.md requires for it.
4. **Storage port and snapshot.** The snapshot port takes a policy decider from `riffdb-commit`
   that, per protected row, returns the closed evidence request and then visible, hidden or refused;
   storage evaluates no policy expression and the default refuses. A snapshot carries the hidden
   positions and their retained dependencies; the runtime sees only absence, and the post-read mask
   of decision 2 is removed.
5. **Recheck unchanged.** Decision 4's verifier re-reads each retained dependency and the
   relationship evidence in the write transaction. A hidden row that became visible is a changed
   decision: rollback and reevaluation, which then reads its ranges and predecessors.
6. **Supersedes** decision 2's mask of the materialized snapshot. Decisions 1 to 9 otherwise stand.
7. **Proof.** At the commit crate's public boundary under group durability, RED before WP-1022
   lands this amendment: `a_hidden_read_row_answers_absent_whatever_its_size` and
   `a_hidden_delete_row_answers_absent_whatever_its_cascade_holds` give the missing-key outcome for
   the hidden row, and the same command over a visible row still answers `ResourceLimit`.

### Amendment 2: every hidden row a command reads is charged as absent (accepted 2026-12-05)

Amendment 1 charges a hidden binding as absent, but two reads still charge a hidden row's bytes.
A `create` binding over an occupied key reads and charges the whole row, so a large row answers
`ResourceLimit` where a small one answers the duplicate outcome. A visible `delete` parent's cascade
predecessors are read and charged whatever their own policy hides. Both disclose size.

1. **Rule.** A row a command reads and the principal may not Read is charged in the command read
   state exactly as an absent observation of its target. Its real version stays a dependency
   outside the charge (Amendment 1 item 2). Occupancy (decision 7) remains the only accepted
   inference, and indexed selection stays with WP-1023.
2. **Create.** A `create` binding's occupied row enters the snapshot as occupancy: its key and
   retained version, charged as absent, with no fields. This holds whether or not the row is
   protected, because a create never reads the occupied row's fields. The binding takes its
   duplicate outcome as today, and no policy decision or coverage change is needed.
3. **Cascade predecessors.** Each present predecessor of a protected entity is decided by Read in
   the read view (Amendment 1 item 1). A predecessor whose entity's policy the grant does not
   name is hidden. A hidden predecessor is charged as absent. Its prior image, which the cascade
   delete still needs, is held outside the read-state charge. It is bounded by the staged write
   bound that its delete record counts against.
4. **Write bound.** A cascade whose real delete records exceed the staged write bound answers the
   cascade's declared refusal, never `ResourceLimit`. Decision 7 already accepts a cascade
   refusal as an occupancy inference: it shows that predecessors exist, never which ones or their
   fields. Visible predecessors are unchanged.
5. **Recheck unchanged.** Decision 4 re-proves each predecessor decision in the write
   transaction. A changed decision rolls back and reevaluates.
6. **Proof.** Each proof runs at the commit crate's public boundary under group durability and is
   RED before WP-1022 lands this amendment:
   - `a_hidden_occupied_create_row_answers_its_duplicate_outcome_whatever_its_size`: a create over
     a hidden 1 MB row beside sixteen visible 1 MB reads answers the duplicate outcome, as it does
     over a small row.
   - `hidden_cascade_children_never_change_a_visible_delete_answer`: a visible parent whose hidden
     children exceed the read-state bound answers as it does with small hidden children.

### Amendment 3: the second Amendment 2 proof (accepted 2026-12-05)

Amendment 2 item 6's second proof has hidden children alone exceed the read-state bound. Item 4
answers the cascade refusal once hidden children's delete records pass the staged write bound,
which equals the read-state bound, so a delete whose hidden children alone exceed it never
reaches the visible answer the proof compares.

1. **Proof.** `hidden_cascade_children_never_change_a_visible_delete_answer`: a visible parent
   whose visible reads plus hidden children exceed the read-state bound answers as it does with
   small hidden children. Item 6 otherwise stands.

### Amendment 4: a hidden child the principal may not delete (accepted 2026-12-05)

Amendment 2 item 3 deletes a hidden cascade predecessor with its parent, but a principal whose
policy hides a child may also be denied Delete on it. WP-1022 reproduced it: a visible parent with
one such child answers `AuthorizationDenied` where a childless parent is deleted, disclosing that a
hidden child exists.

1. **Rule.** A hidden predecessor's Delete is decided in the read view with its Read (Amendment 1
   item 1). A hidden predecessor whose Delete denies it cuts off its binding as item 4 does: the
   delete answers that binding's declared cascade refusal, writes nothing, and never answers
   `AuthorizationDenied`. The refusal is decision 7's accepted occupancy inference and discloses
   nothing beyond it: not which children, their fields, their count, or why the cascade refused.
2. **Visible predecessors unchanged.** A predecessor the principal may Read but not Delete is not
   hidden, so decision 2's `AuthorizationDenied` still answers it.
3. **Every cascade has a declared refusal.** The compiler requires a `cascade` outcome on every
   `delete` binding of an entity whose delete policy is `cascade`, and allows such a binding only
   in a collection delete, so no cascade lacks one.
4. **Recheck unchanged.** Decision 4 re-proves each predecessor's Read and Delete decisions in the
   write transaction; a changed decision rolls back and reevaluates.
5. **Proof.** At the commit crate's public boundary under group durability, RED before WP-1022
   lands this amendment: `a_hidden_child_the_principal_may_not_delete_answers_the_cascade_refusal`
   gives a parent whose only child is hidden and not deletable the cascade refusal, never
   `AuthorizationDenied`, and a parent whose child is hidden and deletable is deleted.

### Amendment 5: hidden cascade children are charged outside the read state (accepted 2026-12-05)

Amendment 2 item 1 charges a held hidden predecessor as an absent observation, and every cascade
delete range entry is charged too. Both are a fixed charge per hidden child against the 16 MiB
read-state bound. A caller who can delete pads its visible reads to just under the bound: no hidden
child answers the delete's outcome and one answers `ResourceLimit`, nothing is written either way,
and stepping the padding down reads the exact hidden count without deleting anything.

1. **Rule.** Cascade discovery, meaning a delete binding's cascade range entries, and each held
   hidden predecessor (its absent charge and its retained version) are charged outside the
   read-state bound. No visible answer depends on a hidden child's presence, size or count through
   that bound. Visible predecessors stay charged as today.
2. **What bounds the uncharged part.** The compiler's cascade proof: at most the declared maximum
   plus one entry per relationship and root, at most 256 cascade instances per command
   (root maximum times one plus the sum of maxima), and the 16 MiB collection graph bound on
   declared value bytes. Held prior images stay under Amendment 2 item 3's staged write bound.
3. **What remains inferable.** The cascade refusal over a declared maximum counts every child.
   A caller who can create and delete visible children can therefore learn a hidden count up to
   the maximum. That refusal is decision 7's accepted occupancy inference, so decision 7's "count
   of hidden rows" clause holds only for counts beyond a cascade's declared maximum. The handbook
   and release notes drop "never their count".
4. **Recheck unchanged.** Decision 4 and Amendment 2 item 5 still re-prove each predecessor
   decision and retained version in the write transaction.
5. **Proof.** At the commit crate's public boundary under group durability, RED before WP-1022
   lands this amendment: `hidden_cascade_children_never_tip_the_read_state_bound` pads a visible
   delete's reads to the largest size that still deletes with no hidden child, and the same
   delete with 1 and with 12 hidden children at that margin gives the same answer.

### Amendment 6: a cascade reserves its declared maximum against the count bounds (accepted 2026-12-05)

Amendment 5 left the per-command count bounds counting discovered children. The read-target and
read-dependency counts (4,096 each) count every discovered child, so a caller who pads visible
targets to just under 4,096 sees no hidden child delete and one answer `ResourceLimit`. Deleting a
child also derives index work the compiler does not bound for cascades: its static proof adds each
relationship's maximum to the validation-target count (65,535) but adds no child index deltas, no
entity mutations, and runtime checks those positions against 4,096, not 65,535. A child therefore
also counts against the entity-mutation bound (4,096), the index-delta bound (4,096), the index
work-unit and validation-position bounds, and the affected index-epoch targets and their state
bytes. The first child of a relationship adds its index-epoch targets, so even presence shows.

1. **Reserve.** At admission, a request's cascade discovery reserves its worst case, computed from
   the plan, the schema and the submitted roots alone: for each cascade range with entry limit
   `maximum + 1` over child entity `C`, `maximum + 1` read targets, read dependencies and entity
   mutations, and the index entry deltas, work units, validation positions, affected index-epoch
   targets and state bytes that deleting `maximum + 1` rows of `C` derives at most. Each bound is
   checked against the visible count plus the reserve, in place of the children actually
   discovered, so every answer depends only on visible targets and declared maxima.
2. **Correction to Amendment 5 item 1.** For these counts the children are not outside the bound:
   they are charged at the declared maximum, inside it. Amendment 5 stands for the read-state bytes.
   Its item 2 also over-states the bound: discovery reads `maximum + 1` per relationship and root,
   which can pass DEL-004's 256; the reserve uses that exact figure.
3. **Consequence.** A cascade delete whose visible counts plus its reserve exceed a bound answers
   `ResourceLimit`, writing nothing, even when the parent has no children. A cascade with few
   visible targets is unaffected.
4. **Stored formats unchanged.** Every structural cap stays 4,096 or as today; the reserve keeps the
   actual counts within them. No storage key, record or envelope changes.
5. **Proof.** At the commit crate's public boundary under group durability, RED before WP-1022
   lands this amendment: `hidden_cascade_children_never_tip_a_count_bound` pads a visible delete to
   the largest read-target count that still deletes with no hidden child, and does the same at the
   index-delta bound; at each margin 0, 1 and 12 hidden children give the same answer.

### Amendment 7: hidden cascade children are charged outside the write bounds (accepted 2026-12-05)

Amendment 2 item 4 answers the cascade refusal when a cascade with a held hidden child passes a
write bound. Those bounds charge each deleted child's prior image: the 15 MiB less 64 KiB
evaluated-command bound, the conservative write-set sizing against the 16 MiB staged write cap
(twice per prior image), and the staged batch's semantic charge (16 MiB). A caller who can delete
pads visible writes to just under a bound: no hidden child answers the delete's outcome and one
answers the refusal, and bisecting reads a hidden child's existence and encoded size to about a
byte. Vector evidence has the same class: a deleted child with a vector production adds evidence
read targets, which count against the 4,096 validation-target bound, and an evidence delete
transition to the write-set sizing only when the hidden child has evidence.

1. **What a delete writes.** Verified in the codecs: a delete's durable records carry no prior
   image. The row is removed and its chain head written; the changelog delete carries the key
   and a 32-byte hash of the prior record; the commit and provenance records carry key-sized
   references; each index delete carries its key; an evidence delete carries keys and a bounded
   observation. The evaluated command and the commit intent are never encoded durably. A prior
   image is in-memory evidence only.
2. **Rule.** A held hidden predecessor's prior image is charged in none of the evaluated-command
   bound, the write-set sizing or the staged semantic charge, and its evidence delete transition
   and evidence read targets are not counted where discovered. No answer depends on a hidden
   child's presence, size, count or evidence through these bounds. Visible predecessors are
   charged as today.
3. **Reserve against the structural caps.** In their place, each cascade range over child entity
   `C` reserves `maximum + 1` times the worst-case persisted bytes of one delete of `C`: the row
   delete and chain head at `C`'s maximum key bytes, the changelog key and hash, the commit and
   provenance references, one index delete per index of `C` at that index's maximum key bytes, and
   one evidence delete transition per vector production of `C` at the maximum observation charge.
   The write-set sizing and the staged semantic and reserved charges are checked as visible plus
   this reserve, so the 16 MiB staged write cap, and the changelog frame bounds it sits within,
   still hold every byte written. The evidence read targets reserve `maximum + 1` times `C`'s
   vector productions against the 4,096 bound, as Amendment 6 does for its counts.
4. **What bounds the prior images.** Held hidden prior images are bounded by `maximum + 1` times
   `C`'s maximum encoded row size per range. Every cascade is a collection command, so the
   compiler's 16 MiB collection graph bound already counts each deleted child at that size.
5. **Consequence.** A visible overflow of any of these bounds answers `ResourceLimit`, never the
   cascade refusal. This replaces Amendment 2 item 4 and the "held prior images stay under the
   staged write bound" clause of Amendment 5 item 2. The cascade refusal remains only for more
   children than the declared maximum (DEL-007) and for Amendment 4's undeletable hidden child.
6. **Correction.** The handbook and release notes drop the statement that a caller can bound a
   hidden subtree's aggregate size; it came from an interim ruling, not accepted text. The only
   inference a cascade keeps is Amendment 5 item 3's count up to the declared maximum.
7. **Proof.** At the commit crate's public boundary under group durability, RED before WP-1022
   lands this amendment:
   - `hidden_cascade_children_never_tip_the_write_bound`: a visible delete padded to the largest
     write that still deletes with no hidden child gives the same answer with 0, 1 and 12 hidden
     children, with 1-byte and with large bodies, and one more byte answers `ResourceLimit` for
     each.
   - `hidden_cascade_vector_evidence_never_tips_a_bound`: at the write margin and at the evidence
     read-target margin, hidden children with and without evidence give the same answer as none.

### Amendment 8: the second Amendment 1 proof under the 4 MiB write-graph bound (accepted 2026-12-07)

Amendment 1 item 5's second proof (`OBL-0424-10`) has a cascade parent's children alone exceed
the 16 MiB read-state bound. ADR-0039 Amendment 2 decision 6 and SPEC `DEL-004` refuse at
compilation any command whose declared write graph, cascade deletes included, can pass 4 MiB, so
a cascade's children alone can no longer exceed the read-state bound.

1. **Proof.** `a_hidden_delete_row_answers_absent_whatever_its_cascade_holds` (`OBL-0424-10`): a
   delete binding of a hidden cascade parent whose children, with the command's visible reads,
   exceed the read-state bound answers the missing-key outcome, while the same delete over the
   visible parent answers `ResourceLimit`. Amendment 1 item 5 otherwise stands.

## Options considered

1. **Refuse the whole command on any hidden row:** no masking and no retry, but `AuthorizationDenied`
   versus `Missing` is the existence bit RAP-007 and ADR-0153 decision 4 forbid. Rejected.
2. **Gate every observation, mutate rows included, by Read:** hides an owner's private row from its
   own update wherever update is granted more widely than read, and contradicts the per-mode
   operations role compilation derives. Rejected (decision 1).
3. **Decide only at commit, without masking:** the runtime has already evaluated the hidden row, so
   the `else` outcome could only come from a second evaluation in the writer. Rejected.
4. **Evaluate policy inside the runtime:** gives the deterministic runtime relationship reads and
   principal facts (AGENTS.md boundary 4). Rejected.

## Consequences

- A `mutate` or `delete` of a row the principal can neither change nor read now returns and
  persists the binding's absence outcome instead of `AuthorizationDenied`; a readable row keeps
  today's refusal.
- Saga, scheduler, reaction and reimport principals that bind protected entities need grants
  covering decision 1, or decision 3 refuses them.
- The writer gains one policy evaluation per protected present observation at evaluation and again
  at commit, at most one relationship probe each (RAP-002), and a capability read for every command
  that binds a protected entity. Unprotected commands pay nothing.
- Outcomes persisted before this change replay unchanged to the principal that already received them.
- Deferred: policy before indexed selection (RAP-006); timing inference beyond ADR-0111's boundary.

## Standing design tests

- **Interface safety:** no request field, CLI flag, MCP argument, SDK option, configuration or
  contract construct is added. No caller or author can skip, narrow or defer observation authority,
  choose denial over absence, or name a principal; the read-only lane loses its unchecked path.
- **Scale:** per observation, one compiler-bounded policy evaluation (RAP-004) and at most one
  indexed probe, over observations already capped by the plan and the 4,096-target snapshot bound.
  No scan, no state outside the command's partition, no principal-specific cache (RAP-014).

## Checks

WP-1022 writes each proof first and runs it RED on main, under production durability
(`CoordinatorDurability::Group`). OBL-0424-1 and 2 are the existing gRPC tests; OBL-0424-3, 4, 7
and 8 run through a real riffdbd in `tests/grpc/`; OBL-0424-5 at the commit crate's public boundary
with a test-fixtures hook, no sleeps; OBL-0424-6 in `tests/public_guarantees/`. Each test asserts
the outcome name, the absence of every hidden field in the response and in a replay, and, for a
mutating command, that idempotency and provenance record exactly the released outcome.
