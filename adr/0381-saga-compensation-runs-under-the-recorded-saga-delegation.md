---
adr: "0381"
title: Saga Compensation Runs Under The Recorded Saga Delegation
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0378]
amends: [ADR-0334, ADR-0377]
supersedes: []
requirements: [SEC-001, WF-005, WF-013, REC-001, TXN-042]
packages: [WP-954]
obligations:
  - id: revoked-capability-compensates
    description: A saga whose starting capability is revoked after an effectful step is cancelled by its owner or an unscoped orchestrator, compensates under the capability pinned on that step, reaches Compensated, and retire-before succeeds.
    package: WP-954
    proof: cancel_compensates_under_the_pinned_capability_after_revocation_and_retire_before_succeeds
  - id: expired-capability-compensates
    description: Compensation completes when the pinned capability has expired, and row policy is evaluated with the principal facts of that capability as authorised, not as they would be today.
    package: WP-954
    proof: compensation_completes_after_the_pinned_capability_expired_using_its_recorded_principal_facts
  - id: revocation-stops-forward-work
    description: After revocation no forward step commits; a pinned capability never authorises a forward step.
    package: WP-954
    proof: pinned_capability_never_authorises_a_forward_step
  - id: pin-closed-to-declared-compensation
    description: A pin authorises only the declared compensating command of its own committed effectful step with the input derived from the start input and ledger outcomes; any other command, step, input, tenant, or partition is denied.
    package: WP-954
    proof: pinned_capability_authorises_only_the_declared_compensation_of_its_committed_step
  - id: forged-authority-refused
    description: A compensation authority value that does not match the stored saga row and its pinned capability is refused before and after evaluation.
    package: WP-954
    proof: forged_saga_compensation_authority_is_refused
  - id: grant-immutable-per-capability
    description: A capability record is insert-once, revocation changes only lifecycle and revision, and no operation deletes a record or changes its grant, audiences, issue and expiry times, or row-policy principal.
    package: WP-954
    proof: capability_grant_and_principal_facts_are_immutable_per_capability_id
  - id: resume-during-compensation
    description: An unscoped orchestrator resumes a compensating saga without any authority comparison and without changing retained authority, and cancel never rebinds authority.
    package: WP-954
    proof: unscoped_orchestrator_resumes_a_compensating_saga_without_rebinding_authority
  - id: denied-compensation-retries
    description: A compensation denied under its pinned grant parks as CompensationFailed with no outcome, and a resume retries the same identity.
    package: WP-954
    proof: denied_compensation_parks_and_resume_retries_the_same_identity
  - id: cancel-with-no-handler
    description: Cancel after an effectful step with no compensation handler parks the saga as CompensationFailed with reason NoHandler; the test first records the internal-defect loop of the unpatched code.
    package: WP-954
    proof: cancel_after_an_effectful_step_without_a_handler_parks_with_a_reason
  - id: abandon-eligible-states
    description: An unscoped full-role orchestrator abandons a CompensationFailed saga from each stuck reason; the saga becomes AbortedUncompensated recording operator, reason, and the exact uncompensated steps, and retire-before succeeds.
    package: WP-954
    proof: abandon_ends_a_stuck_saga_from_each_eligible_reason_and_records_the_uncompensated_steps
  - id: abandon-refused-otherwise
    description: Abandon is refused for any other caller and for a saga whose compensation can still run.
    package: WP-954
    proof: abandon_is_refused_for_scoped_callers_and_for_sagas_that_can_still_compensate
  - id: conversion-pins-revoked-saga
    description: The offline conversion of a saga whose capability was revoked yields pinned ledger entries and a saga that compensates.
    package: WP-954
    proof: offline_conversion_of_a_revoked_capability_saga_yields_a_pinned_compensable_saga
  - id: conversion-covers-wal-and-journal
    description: The offline conversion carries saga rows held only in the saga write-ahead file or in journal saga frames, and loses no saga.
    package: WP-954
    proof: offline_conversion_carries_sagas_from_the_sagalog_and_journal_frames
  - id: old-format-refused
    description: The new server treats an old-format saga row, saga log, or saga frame as a typed format error naming the offline upgrade, never as absent, and a predecessor binary refuses a converted store.
    package: WP-954
    proof: old_format_saga_row_is_a_typed_format_error_naming_the_offline_upgrade
  - id: saga-v2-fixture
    description: The V2 saga instance encoding has a frozen golden fixture that round-trips byte for byte.
    package: WP-954
    proof: stored_saga_instance_v2_golden_fixture_round_trips
  - id: crash-during-compensation
    description: A process crash at each point of a pinned compensation and of an abandon converges on restart to one compensating commit per step and one terminal row.
    package: WP-954
    proof: crash_during_pinned_compensation_or_abandon_converges
review_triggers:
  - Any operation changes a capability's grant, audiences, issue or expiry time, or row-policy principal in place, or deletes a capability record.
  - A pinned capability authorises a forward step, a command the pinned plan does not declare as that step's compensation, or a step that is not a committed effectful ledger entry.
  - Compensation consults the lifecycle or expiry of a capability, or cancel or resume rebinds authority for compensation.
  - Abandon is available to a scoped principal, on a public application or MCP surface, or for a saga whose compensation can still run.
  - The running server decodes an old-format saga row, or treats one as absent.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0381: Saga Compensation Runs Under The Recorded Saga Delegation

## Context

Compensating steps are authorised like forward steps, against the saga's live retained capability (`authorize_saga_step`, `riffdb-policy/src/authorizer.rs:501`), so a revoked or expired capability blocks the undoing of effects already committed. Commit `258776637` let cancel rebind retained authority to a no-wider canceller, which can strand a saga: authority only narrows and anything able to finish is wider. `CompensationFailed` has no exit at all: cancel and resume both stop at it (`saga_operations.rs:656`, `:931`) and it is not terminal, so it blocks `retire-before` forever. The maintainer decided on 2026-11-21: (A) pin, on each ledger entry, the capability that authorised that forward step, and compensate that step under exactly that capability's stored grant, ignoring lifecycle and expiry; no grant is copied into the saga row. (B) An explicit audited abandon by an unscoped full-role orchestrator ends a stuck saga as `AbortedUncompensated`. Before 1.0.0 an upgrade may be offline but must not lose data.

Read at `ec8f88f12`, not executed. Capability creation is insert-once (`administration.rs:4503`); `revoked()` rebuilds the record changing lifecycle and revision only (`capability.rs:360`); the reviewer reports no delete, which I did not disprove. A starter holds `ExecuteSaga(lineage, saga)`, not permissions on step commands (`capability_grant.rs:276`); the command closure comes from the pinned plan, and today's delegation allows every command of the role (`saga_operations.rs:1509`). Row policy needs a `PrincipalFactBindingV1` built from the capability record: revision, audiences, issue and expiry times, row-policy principal, actor kind, tenant, and the grant's principal facts (`current.rs:137`). Service-audit rows carry capability id and revision (`AuditPrincipalV1`). A saga row lacking the V1 magic is read as "not a saga" (`saga.rs:198`); saga state also lives in a `.sagalog` file and in journal saga frames. On 2026-11-21 the maintainer decided that the new saga encoding, like ADR-0379's retirement, exists only on catalog V3, written once by the 0.3.0 conversion. This record depends on ADR-0378 and amends ADR-0334 and ADR-0377; 0377 and 0378 are still proposed, so they must be accepted first, in number order.

## Decision

1. **Invariant.** A capability's grant, audiences, issue and expiry times, actor kind, tenant, and row-policy principal are immutable for the life of its capability id, and a capability record is never deleted. Only lifecycle and revision change. This record makes that a stated guarantee with a test and a review trigger.
2. **Pin per step.** Each step ledger entry gains `StepAuthorityPinV1`: `Pinned { capability_id, capability_revision }`, the capability and revision that authorised the forward commit, or `Underivable`, written only by the offline conversion. The pin is written with the entry at `AdvanceSagaStep` from the principal of the step commit's own audit row, which is atomic with that commit; the executor that received the commit may use the equal values it submitted. Nothing else is stored: every other input is read from the immutable capability record.
3. **Compensation authority.** `riffdb-auth` gains `SagaCompensationAuthority` and `riffdb-policy` gains `authorize_saga_compensation`. The authorizer loads the saga row and the pinned capability record itself, as `resolve_current_saga_step` does, and trusts nothing in the authority value beyond the saga id and fence. It allows only when: the row is non-terminal with a pending `Compensate` invocation matching the fence; that step's ledger entry is committed, effectful, not compensated, and `Pinned`; the command and plan hash are the compensation the pinned saga plan declares for that step; the invocation input equals the input derived from the saga's start input and ledger outcomes; the pinned grant holds `ExecuteSaga` for this lineage and saga in the saga's tenant; and partition scope and row policy pass, evaluated with the binding built from the stored record and the pinned revision. Lifecycle and expiry are not read. Approval is never required for a compensation.
4. **Post-evaluation twin.** Compensating commands carry a post-evaluation authorizer that repeats decision 3 against transaction-current state, in place of the live-capability one forward steps use.
5. **Principal facts are those at authorisation.** A starter later removed from an organisation, or whose capability was revoked for that reason, still compensates under the facts its capability carried when the step was authorised. This is intended.
6. **Forward steps unchanged.** Forward invocations keep the live retained capability and ADR-0377 resume rules. A pin never authorises forward work. Per-step checking replaces the role-wide command allowance for compensations only.
7. **Stuck states.** A compensation that cannot proceed parks the saga as `CompensationFailed` with a stored closed reason: `OutcomeNotSuccess` (the compensating command committed a non-success outcome), `DeniedUnderPin` (decision 3 or 4 denied; nothing committed), `NoHandler` (the next uncompensated effectful step declares no compensation), or `AuthorityUnderivable` (its pin is `Underivable`). Compensation never produces `BlockedAuthority`. Reverse order stays strict: the saga parks at the first such step.
8. **Cancel and resume.** Who may cancel or resume is unchanged: same tenant, the saga's execution role, and owning principal or unscoped full-role orchestrator. Cancel never changes retained authority; `cancelled_retained_authority` is removed. Cancel of a `BlockedAuthority` saga with a pending `Compensate` invocation moves it to `Compensating`. Cancel that reaches an effectful step with no handler parks with `NoHandler` instead of today's internal-defect loop (`saga_operations.rs:1798`); the regression test records that loop first. Resume of a saga that is compensating, or `CompensationFailed` with `DeniedUnderPin`, makes no authority comparison, changes no authority, and re-drives the same identity, which is vacant after a denial. Resume of the other reasons changes nothing. ADR-0378's token advance on cancel of a running saga stays.
9. **Abandon.** A new operator operation `AbandonSaga(saga_id, reason)` on the administration gRPC surface and CLI only, not MCP and not the application SDK surface. The caller must be an unscoped full-role orchestrator in the saga's tenant. It is allowed only when the saga is `CompensationFailed`; a compensation "can still run" exactly when the saga is not `CompensationFailed`, that is, its next step has a handler, a derivable pin, no committed non-success outcome, and no recorded denial awaiting a resume. For `DeniedUnderPin` the operator chooses between resume and abandon. Abandon is one fenced saga transition to terminal `AbortedUncompensated` storing the operator's principal and capability id, the bounded reason text, the time, and the exact list of committed effectful steps left uncompensated, with a service-audit row carrying the same. No command runs.
10. **Audit and provenance.** A compensating commit's audit row carries an explicit discriminator that it ran under the pinned grant of the named capability and revision, which may be revoked or expired. The builder adds it as the least closed-set extension of the audit record, inside the same format advance. Provenance gains no field; the actor stays the delegated saga actor.
11. **Encoding.** The saga row becomes `StoredSagaInstanceV2` (magic `riffdb.saga.instance/v2`): V1 plus the pin on each ledger entry, the stuck reason, and the abandon record. The saga log header and saga journal frames advance with it. The encoding exists only on catalog V3 stores: there the server writes and reads V2 only, while until ADR-0384's switch a catalog V2 store keeps today's V1 saga behaviour and never holds a V2 row. An old-format row, log, or frame is a typed format error naming the offline upgrade, never "not a saga". A golden V2 fixture is frozen; the V1 fixture is kept as conversion input. Predecessor binaries refuse a converted store at preflight.
12. **Offline conversion.** The node is stopped and `riffdbd --convert-storage <ALIAS> [start args]`, the host of ADR-0379 decision 12 and ADR-0384 decision 7 (WP-956), runs the saga conversion as a registered conversion. The conversion alone keeps a V1 decoder. Order within the host's preparation, all before any journal file is removed and under the markers as found: (1) the host's recovery to the tail folds journal saga frames into saga rows; (2) the saga conversion's preparation reads the `.sagalog` and the recovered rows, folds the log into its staged set and checks every staged row decodes; (3) only then does the host hydrate stubs and remove the journal files (ADR-0384 decision 10 (ii)); the `.sagalog` stays. The conversion commits only after ADR-0384's cut, on the catalog V3 store: it rewrites every row as V2 and leaves a V2 log and no V1 frame; the `.sagalog` therefore survives until those commits. For each committed effectful ledger entry the pin is derived by capability id, never by revision equality: from the principal of the step commit's audit row when retained; otherwise from the saga's retained authority, which under the ADR-0377 subset rule is never wider than what authorised an earlier step. The named capability record must exist; if no evidence names one, the entry is `Underivable`, the saga id and step are listed in the report, and the saga later parks as `AuthorityUnderivable` if that step must be compensated. Rows that are `BlockedAuthority` with a pending `Compensate` invocation are written as `Compensating`. Nothing is dropped.
13. **Host, order, and writer.** The host is WP-956 and is a dependency of WP-954, which also depends on WP-965 for catalog V3; `riffdb storage upgrade` is not used. The conversion runs once, inside ADR-0384's 0.3.0 conversion, and nowhere else: no in-place writer advance and no conversion of saga rows on a catalog V2 store is built. Its commit order is ADR-0384's cut, then the saga rows, then (after validation) the promotion retirement; the promotion's receipt join and complete validation run in preparation, before any commit, over the store exactly as the promoting release wrote it, and the saga conversion reads nothing the cut or the retirement writes. The saga conversion is idempotent per row (a V2 row is skipped), so it may take several bounded commits and is repeated by a rerun after a crash. It declares no backup requirement because it decides each row by the row's own form (V1 magic converted, V2 skipped), not by the marker, and a V1 row is rewritten only by its own commit; ADR-0384 decision 18 still takes an old-binary backup before the run. This record claims no format writer; the store's identity is ADR-0384's epoch 2, writer 4.
14. **Specification.** The implementing change adds beside `WF-005`: "`WF-015` Each committed saga step MUST durably record the capability that authorised it. A compensating step MUST be authorised against the stored grant and principal facts of the capability recorded for the step it undoes, irrespective of that capability's later lifecycle or expiry, and MUST NOT be authorised for any other command, step, or input. A capability's grant and principal facts MUST be immutable per capability id. A saga whose compensation cannot proceed MUST remain non-terminal until it is retried or explicitly abandoned by an unscoped operator, and an abandoned saga MUST record the steps left uncompensated."

## Options considered

1. **Pin the capability per step:** chosen by the maintainer; no grant copy, exact authority per effect, and row policy evaluates as it stood.
2. **Copy a narrowed grant into the saga row (earlier draft):** rejected; the grant model has no per-command saga permission to narrow to, and the copy duplicates an immutable record.
3. **Canceller's capability (`258776637`):** rejected; authority only narrows and sagas strand.
4. **Operator takeover of compensation:** rejected; it runs tenant commands under unrelated, wider authority. Abandon runs nothing.
5. **Skip a step that cannot compensate and continue with earlier ones:** not chosen; it breaks strict reverse order. Left as the open question.

## Consequences

- Revocation and expiry stop forward work but never the undoing of committed effects; that is the intended and only weakening of revocation, bounded by decision 3 to at most one declared compensation per committed step.
- Every non-terminal saga now has an exit: compensate, retry after a denial, or abandon. `CompensationFailed` keeps blocking `retire-before` until one of them happens.
- Capability records can never be deleted or edited in place without a new decision record.
- Release-note entry: the offline conversion `riffdbd --convert-storage` runs on the primary under ADR-0384 decision 18's procedure, and followers are bootstrapped again; the new binary refuses an unconverted store and old binaries refuse a converted one; sagas in the conversion report may need an operator abandon; a new operator command exists.
- **Out of scope:** forward-step authority; who may cancel or resume; the ADR-0378 fence and drop; online or mixed-version conversion; an MCP abandon tool.
- **Open question:** when a step cannot be compensated, should earlier steps that can be still compensate before the saga parks, so abandon records fewer uncompensated steps?
- **Could not verify by reading:** that no path deletes or rewrites a capability record (taken from review); how long step-commit audit rows are retained relative to `AdvanceSagaStep`, which decision 2 relies on; the exact encoding the audit discriminator needs; which generated clients expose saga administration and so need the abandon call; whether tenant deletion exists; how export and reimport carry saga rows; whether the worker claims every `Compensating` saga without a caller.

## Standing design tests

- **Interface safety:** no public surface can supply or change a pin, compensate under any authority but the pinned one, or abandon a saga that can still compensate; abandon is unreachable for scoped principals.
- **Scale:** one fixed-size pin per ledger entry (at most 16); compensation authorization reads one saga row and one capability record; abandon is one row transition; no scan.

## Checks

- `tests/service/saga_authority_boundary.rs`: revoked and expired capability through cancel to `Compensated` and `retire-before`; forward denied; pin closed to its declared compensation; forged authority; resume during compensation; denial and retry; cancel with no handler (RED first); abandon from each reason and each refusal.
- `tests/storage_recovery/`: crash coverage for pinned compensation and abandon; old-format row, log, and frame refused with the typed error.
- `tests/storage_recovery/`: offline conversion of derivable, revoked-capability, underivable, log-only, and frame-only sagas, including an interrupted and re-run conversion.
- A storage test for the capability immutability invariant; policy tests for `authorize_saga_compensation`; the golden V2 fixture and `./scripts/check-version-topology`.
- `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`.
