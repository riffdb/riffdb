---
adr: "0425"
title: Indexed Selection Chooses Only Among Rows Its Policy Admits
status: accepted
tier: guarantee
date: 2026-12-04
accepted: "2026-12-04"
acceptance: 'maintainer, in session, 2026-12-04: exact text accepted as it stands at a312bb1cb, including its read-validation change and its amendments of ADR-0264, ADR-0333 and ADR-0424'
requires: [ADR-0424, ADR-0264, ADR-0333, ADR-0111, ADR-0003, ADR-0174]
amends:
  - ADR-0264 decisions 4 and 10, by letting a selector on a protected entity pass over candidates its Update policy hides, within a fixed inspection ceiling, instead of refusing the command at the first hidden candidate (decisions 1 to 3).
  - ADR-0333 decisions 3 and 4, by filtering the mutate any candidate window by policy before conflict acquisition and answering a prefix whose every candidate is hidden as ProvenEmpty (decisions 2 and 3).
  - ADR-0424 decisions 6 and 7, by adding each inspected hidden candidate of a mutate first selection, an empty outcome or a ceiling failure to the read set and to the transaction-current recheck (decisions 4 and 5).
supersedes: []
requirements: [RAP-006, RAP-007, RAP-011]
packages: [WP-1023]
obligations:
  - id: OBL-0425-1
    package: WP-1023
    proof: mutate_first_passes_over_a_hidden_candidate_as_if_it_were_absent
    says: 'Through a real riffdbd, an outsider allocating from a pool whose first slot the owner''s policy hides gets the second slot, and its outcome, replay and persisted record are byte-identical to the same command against a pool without the hidden slot.'
  - id: OBL-0425-2
    package: WP-1023
    proof: a_prefix_of_only_hidden_candidates_answers_as_an_empty_prefix
    says: 'For mutate first and mutate any, a prefix holding only hidden candidates returns, persists and replays the selector''s else outcome byte-identically to an empty prefix, with no AuthorizationDenied and no contention error.'
  - id: OBL-0425-3
    package: WP-1023
    proof: the_selection_inspection_ceiling_refuses_without_a_count
    says: '255 hidden candidates before an admitted one select it; 256 hidden candidates with no admitted one end in the ResourceLimit execution failure, whose response and replay are byte-identical with 256 and with 1,000 hidden candidates.'
  - id: OBL-0425-4
    package: WP-1023
    proof: mutate_any_never_acquires_or_reports_a_hidden_candidate
    says: 'With 16 hidden candidates ahead of an admitted one, and with hidden candidates held by another principal''s lease, mutate any selects the admitted candidate, attempts no acquisition of a hidden candidate''s conflict keys and never returns contention for one.'
  - id: OBL-0425-5
    package: WP-1023
    proof: a_selection_visibility_change_before_commit_reevaluates_the_command
    says: 'At the commit crate''s public boundary, with a test-fixtures hook held between evaluation and commit, a relationship row that makes a passed-over candidate visible (mutate first, empty and ceiling outcomes) or the selected candidate hidden causes one rollback and reevaluation, and the answer matches commit-time visibility; for a non-empty mutate any, a passed-over candidate becoming visible causes none.'
  - id: OBL-0425-6
    package: WP-1023
    proof: a_readable_candidate_the_principal_may_not_update_is_passed_over
    says: 'A candidate the principal may read but whose Update policy denies is passed over, not refused, and the command answers as if it were absent.'
  - id: OBL-0425-7
    package: WP-1023
    proof: selection_row_policy_agrees_across_grpc_mcp_cli_and_driver
    says: 'In tests/public_guarantees, the OBL-0425-1 to 3 fixtures give the same answer through gRPC, the MCP command tool, the CLI and the SDK driver.'
review_triggers:
  - A hidden candidate is selected, refused, acquired, reported as contention, counted, or changes which admitted candidate is selected, other than by the ceiling of decision 3.
  - The ceiling failure carries a count, position, key or field, or differs with the number of hidden candidates beyond the ceiling.
  - The inspection ceiling becomes caller-selectable, or selection inspects more than the ceiling per evaluation.
  - A mutate first selection, empty outcome or ceiling failure commits without re-proving each inspected candidate's decision, or a changed decision is answered other than by rollback and reevaluation.
  - Selection policy filtering adds a conflict key, acquires a hidden candidate's keys, or changes commit order or conflict ownership.
  - A hidden candidate's field values leave the selection read view or reach the runtime.
struck_obligations:
  24f4815247bb2f6c3cdd219e2c85a9f3890a3b989cce06dcccd73cd74a845276: "Applied to SPEC RAP-006 and RAP-007 in the acceptance commit, so no package work remains."
---
# ADR-0425: Indexed Selection Chooses Only Among Rows Its Policy Admits

## Context

ADR-0424 decision 7 left indexed selection out. A selector (`mutate first` or `mutate any`, ADR-0264
and ADR-0333) seeks its prefix (`IndexedSelectionRequest`, `range_entry_limits` of 1 for `first`,
a window of 16 for `any`). `command_policy_transitions` and `check_fault`
(`riffdb-commit/src/command_selection_policy.rs`) then evaluate Update over the selected row as
current and successor, and a denial refuses the whole command with `AuthorizationDenied`. An empty
range takes the selector's `else` outcome (`riffdb-runtime/src/indexed_selection.rs`,
`empty_outcome`). A principal whose policy hides every row of a pool therefore gets
`AuthorizationDenied` when the pool is occupied and `else` when it is empty: an existence bit,
against RAP-007 and ADR-0153 decision 4. `mutate any` also offers hidden candidates to
`try_acquire_mut`, so another principal's hidden row can surface as contention. ADR-0264 decision 10
and ADR-0333 decision 4 chose this refusal deliberately, to keep denial apart from emptiness.
RAP-006, which requires policy before selection, says the hidden row should not take part at all.

Role compilation (`riffdb-query-module/src/application_role.rs`) already gives a selector, which is
always a `mutate` binding, the Update operation, and ADR-0424 decision 3 refuses a capability
without it before any read. What is missing is a selection over the rows that operation admits.

## Decision

1. **Admission.** A selector on a protected entity chooses only among candidates its binding
   operation admits: Update with the candidate as both current and successor, the shape ADR-0424
   decision 1 gives every `mutate` binding. A candidate Update denies is *hidden* for the selection,
   whether or not the principal may read it. Unlike a named key (ADR-0424 decision 2), the caller
   did not name the candidate, so passing over a readable one discloses nothing and refusing it
   would let a row outside the admissible set decide the answer. Eligibility stays index membership
   plus this policy; no business `require` causes a search past the selected row (ADR-0264
   decision 8). Unprotected selectors are unchanged.
2. **Evaluation in the selection read view.** The snapshot reader walks the proven prefix in
   canonical ascending index-key order in one authoritative read view. For each entry it reads the
   candidate row and the policy's relationship evidence in that view and evaluates the decision
   through a typed admission port carrying the authorized command row-policy context, as protected
   query reads already do in `riffdb-storage-redb`. Identical relationship probes within one
   evaluation may be shared. `mutate first` stops at the first admitted candidate; `mutate any`
   collects up to its window of 16 admitted candidates. A hidden candidate's fields never leave the
   read view: the snapshot keeps only its target and observed version. The runtime receives the
   selected row, or an empty range, exactly as if hidden candidates were absent, and stays
   policy-free (AGENTS.md boundary 4).
3. **Inspection ceiling.** One evaluation inspects at most `MAX_SELECTION_POLICY_INSPECTIONS_V1 =
   256` index entries, admitted ones included, inside the command's existing 4,096-target read
   bound. The constant is server-owned, versioned, and not settable by a caller or a contract.
   Reaching it with no admitted candidate ends the command with the existing `ResourceLimit`
   execution failure: persisted and replayed only to its owner (ADR-0424 decision 8), carrying no
   count, position, key or field, and identical however many hidden candidates lie beyond the
   ceiling. If at least one candidate is admitted within the ceiling, the ceiling is never
   reported: `mutate any` proceeds with fewer than 16. This failure is the accepted bounded
   inference for selection under RAP-007: it shows only that a prefix holds 256 or more rows the
   principal may not update ahead of every row it may. Like ADR-0424's occupancy inference, it
   releases no field, version or count.
4. **Dependencies and recheck.** Each inspected hidden candidate influenced the answer, so the
   following outcomes record its entity observation as a read-set dependency (ADR-0003): a
   `mutate first` selection, whose answer depends on the hidden candidates ahead of the selected
   one; an empty outcome; and a ceiling failure, for both modes. The verifier validates those
   versions with the existing `(partition, index)` epoch and selected-row version. Inside the
   write transaction, `recheck_row_policy` and the execution-failure check (ADR-0424 decision 4)
   re-evaluate every inspected candidate's decision over the transaction-current row and re-read
   relationship evidence, beside the selected row's existing Update transition. A hidden candidate
   now admitted, or a selected candidate now hidden, is a dependency change: the candidate commit
   rolls back and the command reevaluates within the existing three-evaluation budget, and
   exhaustion is the existing typed retryable failure. It is never a denial, never an `else`
   outcome taken on stale visibility, and never a mutation of the previous candidate. A non-empty
   `mutate any` keeps ADR-0333 decision 5: no promise of first, so passed-over candidates add no
   dependency and the selected candidate's version and recheck suffice.
5. **`mutate any` acquisition.** Discovery filters the window by decision 2 before any
   `try_acquire_mut`, so a hidden candidate's conflict keys are never requested and a hidden
   candidate never yields contention. Pinned verification under the lease re-evaluates the pinned
   candidate's decision in the pinned read view; a candidate now hidden is released and passed over
   like one consumed concurrently. `ProvenEmpty` means no admitted candidate in the whole prefix
   within the ceiling, re-proven under the input-derived lease by a fresh filtered walk.
6. **Ordering and conflicts.** Conflict keys stay derived before any read (ADR-0264 decision 3,
   ADR-0333 decision 2); no key is added, none is acquired for a hidden candidate, and commit order
   and conflict ownership do not change. For `mutate first` every candidate already lies inside the
   held prefix-derived conflict domain, so the new read-set entries guard non-command writers and
   policy fields only. Read validation does change: decision 4 adds up to 256 entity observations
   per selection and policy rechecks over them. Relationship evidence stays outside the read set
   and is re-read in the write transaction, as ADR-0424 decision 6 says. The human review of this
   record is the review AGENTS.md requires for a change to read validation.
7. **What stays a refusal.** Command and scope authorization, ADR-0424 decision 3's coverage
   refusal, a capability that no longer matches, a denied root-validation read (ADR-0424
   decision 2), and a successor the selected row's policy denies (RAP-010) still refuse with
   `AuthorizationDenied` and persist nothing. Each concerns the command or an admitted row, never a
   hidden one.
8. **Explain and diagnostics.** For a selector on a protected entity, explain adds that it is
   policy-filtered and names the ceiling, with no data or count. No diagnostic, metric, trace field
   or audit record carries an inspected count or a hidden key; inspected work is charged to the
   command's existing budgets.
9. **SPEC.** WP-1023 appends to `RAP-006`: "An indexed selection binding over a protected entity
   MUST choose only among candidates its binding operation's policy admits, evaluated in canonical
   index order in the selection's read view, so that its outcome equals the outcome with every
   hidden candidate absent (ADR-0425)." It appends to `RAP-007`: "For indexed selection, the
   accepted bounded inference is that a prefix holding the fixed inspection ceiling of hidden
   candidates ahead of every admitted one ends the command with the resource-limit failure, which
   carries no count, position, or key (ADR-0425)."

## Options considered

1. **Keep refusing at a hidden candidate (ADR-0264 decision 10):** keeps the existence bit between
   an occupied and an empty pool, and lets a hidden row block an admissible allocation. Rejected.
2. **Gate eligibility by Read, refusing readable rows Update denies:** a row outside the admissible
   set would decide the answer, and a pool of visible but reserved slots would refuse every
   allocation. Rejected (decision 1).
3. **Unbounded filtering:** removes the ceiling bit but makes writer-side recheck and selection work
   scale with hidden population. Rejected.
4. **A compiler-sealed `within N` per selector, as ADR-0174 does for queries:** lets an author raise
   the ceiling where pools are mostly hidden, at the cost of a grammar and IR version. Deferred until
   a consumer needs more than 256; a policy-aligned index prefix is the intended remedy meanwhile.
5. **Answer a ceiling with `else` or contention:** `else` would assert an emptiness that is not
   proven, and contention would invite retries that cannot succeed. Rejected.

## Consequences

- A protected selector allocates past rows the principal may not update. Today such commands get
  `AuthorizationDenied`; they now get an allocation, the `else` outcome or the ceiling failure.
  No persisted outcome changes, since a denial persisted nothing.
- `mutate first` on a protected entity now means the first admitted candidate. Plan bytes and
  identities are unchanged; the semantics change only where hidden candidates exist.
- Authors should put the policy-discriminating field (owner, team) in the selector's index prefix
  so hidden rows do not share it; the handbook says so, and the ceiling makes the cost visible.
- A selection past hidden rows costs up to 256 policy evaluations at evaluation and again in the
  writer. Unprotected selectors and prefixes whose first candidate is admitted pay one, as today.
- Deferred: a per-selector ceiling (option 4); timing inference beyond ADR-0111's boundary.

## Standing design tests

- **Interface safety:** no request field, CLI flag, MCP argument, SDK option or contract construct
  is added. No caller or author can skip the filter, choose refusal over absence, set the ceiling,
  or learn a hidden candidate's key, count or position; a selector cannot opt out of policy.
- **Scale:** at most 256 inspected entries and their compiler-bounded probes (RAP-004) per
  evaluation, three evaluations, and one recheck of the same set in the writer. Snapshot memory is
  one target and version per hidden candidate. No work scales with pool or hidden population.

## Checks

WP-1023 writes each proof first and runs it RED on main under production durability
(`CoordinatorDurability::Group`). OBL-0425-1 to 4 and 6 run through a real riffdbd in `tests/grpc/`;
OBL-0425-5 at the commit crate's public boundary with a test-fixtures hook and no sleeps;
OBL-0425-7 in `tests/public_guarantees/`. Each test asserts the
outcome name, the absence of every hidden key and field from the response, replay and explain
output, and that idempotency and provenance record exactly the released outcome.
