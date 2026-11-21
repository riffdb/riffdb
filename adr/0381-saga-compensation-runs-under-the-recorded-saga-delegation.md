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
    description: A saga whose starting capability is revoked after an effectful step is cancelled by its owner or an unscoped orchestrator, compensates under the recorded delegation, reaches Compensated, and retire-before succeeds.
    package: WP-954
    proof: cancel_compensates_under_the_recorded_delegation_after_revocation_and_retire_before_succeeds
  - id: expired-and-narrowed-capability-compensates
    description: Compensation completes when the starting capability has expired or been narrowed below the compensating command.
    package: WP-954
    proof: compensation_completes_after_the_starting_capability_expired_or_narrowed
  - id: revocation-stops-forward-work
    description: After revocation no forward step commits; forward authorization still requires the live retained capability.
    package: WP-954
    proof: recorded_delegation_never_authorises_a_forward_step
  - id: delegation-closed-to-declared-compensations
    description: The recorded delegation authorises only the declared compensating command of a ledger step whose forward outcome committed as effectful, with the input the saga prepared; any other command, step, input, tenant, or partition is denied.
    package: WP-954
    proof: recorded_delegation_authorises_only_the_declared_compensation_of_a_committed_step
  - id: delegation-no-wider-than-start
    description: The delegation recorded at start is a grant_subset of the starting capability's grant at that authorization, and a start whose grant does not cover every forward and compensating command of the plan is refused.
    package: WP-954
    proof: recorded_delegation_is_no_wider_than_the_starting_grant_and_start_is_refused_otherwise
  - id: delegation-immutable
    description: Cancel, resume, claim, and advance never change the recorded delegation, and cancel no longer changes retained authority.
    package: WP-954
    proof: cancel_and_resume_never_change_the_recorded_delegation_or_rebind_for_compensation
  - id: saga-v2-fixture
    description: The V2 saga instance encoding has a frozen golden fixture that round-trips byte for byte.
    package: WP-954
    proof: stored_saga_instance_v2_golden_fixture_round_trips
  - id: unconverted-store-refused
    description: The new binary refuses an unconverted store at open with a typed format error naming the offline upgrade step, and a predecessor binary refuses a converted store.
    package: WP-954
    proof: unconverted_store_is_refused_naming_the_offline_step_and_predecessor_refuses_a_converted_store
  - id: offline-conversion-carries-every-saga
    description: The offline upgrade converts every V1 saga row to V2 with all other fields byte-equal in meaning, derives a delegation no wider than the stored capability grant, reports each saga whose delegation is underivable, and loses no saga.
    package: WP-954
    proof: offline_saga_conversion_carries_every_saga_and_reports_underivable_delegations
  - id: underivable-saga-terminable
    description: A converted saga without a recorded delegation never compensates under invented authority and is terminated by an authorised cancel as AbortedUncompensated, or AbortedClean when it has no effectful step.
    package: WP-954
    proof: converted_saga_without_a_delegation_is_cancelled_as_aborted_uncompensated
  - id: crash-during-compensation
    description: A process crash at each point of a compensation under the recorded delegation converges on restart to one compensating commit per step.
    package: WP-954
    proof: crash_during_delegated_compensation_converges_to_one_commit_per_step
review_triggers:
  - The recorded delegation authorises a forward step, a command the pinned plan does not declare as a compensation, or a step whose forward outcome is not a committed effectful ledger entry.
  - Anything changes the recorded delegation after admission, or records one wider than the starting grant.
  - Compensation consults the live state of the starting capability, or cancel or resume rebinds authority for compensation.
  - The running server decodes a V1 saga row, or the offline conversion drops a saga or records a delegation it could not derive.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0381: Saga Compensation Runs Under The Recorded Saga Delegation

## Context

Compensating steps are authorised exactly like forward steps: `execute_or_resolve_saga_step` builds a `SagaStepAuthority` from the saga's `SagaRetainedAuthorityV1` and `authorize_saga_step` (`riffdb-policy/src/authorizer.rs:501`) resolves that capability live. A revoked, expired, or narrowed starting capability therefore blocks compensation of effects already committed. Commit `258776637` let cancel rebind retained authority to a no-wider canceller (`cancelled_retained_authority`), which can strand a saga: authority only narrows, a canceller that cannot execute the compensation parks it, and any capability able to finish it is wider and denied. The maintainer decided in session on 2026-11-21: record the saga's delegation durably at start and run compensation under it, independent of the starting capability's later state; a canceller needs only the right to cancel; revocation stops new forward work, and compensation of committed effects always completes. The maintainer also stated that before 1.0.0 format changes need no online or mixed-version handling, but an upgrade must not lose data and may be offline.

What exists, read at `0517bbb20` and not executed: `SagaExecutionDelegation` (`riffdb-auth`) is compiler-derived and in memory (lineage, saga name, execution role, delegated actor, allowed commands), rebuilt from the pinned bundle each step; the saga row stores the delegated actor id, execution role, pinned contract version, bundle hash, and saga plan hash, and a retained capability reference, but no grant. What is missing is the grant: tenant scope, partition scope, permissions, row-policy grant and principal binding, and field visibility are read from the live capability at every step. The saga row is a hand-written binary under magic `riffdb.saga.instance/v1`, and a row without that magic is treated as not a saga row.

## Decision

1. **Recorded delegation.** Saga admission writes an immutable `SagaRecordedDelegationV1` into the saga row: the canonical `CapabilityGrantV1` the saga may act under, the row-policy principal binding, and the starting capability id, revision, principal id, actor kind, and audience as provenance facts. The command closure is not stored again; it stays derived from the pinned bundle and saga plan hash, which the row already fixes. The field is a closed choice: `Recorded(...)`, always written by admission, or `UnderivableAtConversion`, written only by the offline step in decision 10.
2. **Derivation.** The recorded grant is computed from the grant in the same authorization proof that admits `start_saga`, never from a second read: tenant scope equal to the saga's; partition scope, row-policy grant, field visibility, and scan limit copied; command permissions narrowed to the forward and compensating commands of the saga plan on its lineage; export, reimport, vector-inspection, and administration grants cleared. Admission requires `riffdb_policy::grant_subset(recorded, starting)` and requires the recorded grant to permit every forward and compensating command of the plan; otherwise the start is refused with authorization denied and nothing is written.
3. **Compensation authority.** `riffdb-auth` gains `SagaCompensationAuthority`, constructible only by the saga executor from a stored row and its ADR-0378 step fence, and `riffdb-policy` gains `authorize_saga_compensation`. It allows only when the invocation direction is `Compensate`, the command and plan hash are the compensation the pinned saga plan declares for that step, the step ledger holds that step's forward outcome as committed and effectful and not yet compensated, and the request passes the ordinary evaluation against the recorded grant in the saga's tenant. It reads no capability record and applies no expiry: the delegation is valid while the saga is non-terminal.
4. **Row policy and org scope.** Row policies are those of the pinned bundle, evaluated with the recorded row-policy grant and principal binding, before and after evaluation as today. Tenant scope is fixed by the row. A row-policy or partition denial under the recorded delegation is a deterministic result of data, not of missing authority: the saga moves to `CompensationFailed` with the reason, never to `BlockedAuthority`, and is never reported as `Compensated`.
5. **Forward steps unchanged.** Forward invocations keep `authorize_saga_step` against the live retained capability. The recorded delegation is never consulted for them, so revocation, expiry, or narrowing stops forward work exactly as today, and ADR-0377 resume rules keep governing retained authority.
6. **Cancel.** Who may cancel is unchanged: same tenant, owning principal or unscoped full-role orchestrator, holding the saga's execution role. Cancel no longer changes retained authority; `cancelled_retained_authority` and its tests are removed. After cancel the worker compensates under the recorded delegation with no further caller.
7. **Bounds on the authority.** It can run at most one compensating command per effectful ledger step (at most 16), each under the deterministic step identity, with input the saga prepared from its own input and recorded outcomes. It cannot run a forward step or any other command, cannot be widened, renewed, or transferred, has no public constructor, and ends when the saga is terminal.
8. **Provenance and audit.** The actor stays the delegated saga actor. The authority recorded for a compensating commit is the recorded delegation, identified by saga id and the starting capability id and revision, distinguishable from a live-capability authorization. The service-audit row names the same.
9. **Encoding.** The saga row becomes `StoredSagaInstanceV2` under magic `riffdb.saga.instance/v2`, the V1 layout plus the recorded delegation, with the grant in its existing canonical durable encoding. The running server writes and reads V2 only; it has no V1 reader. The durable format writer and binary reader advance by one and the converted store carries the raised reader floor, so a predecessor binary refuses it at preflight and never meets a V2 row. A golden V2 fixture is frozen, and the V1 fixture is kept as the conversion input.
10. **Offline upgrade.** The new binary refuses a store below the new format writer at open with a typed format error naming the step. The step is the existing stopped-node `riffdb storage upgrade`, extended with one saga conversion in its single offline pass: every V1 saga row, terminal or not, is rewritten as V2 with all fields unchanged. For a non-terminal saga the delegation is derived from stored state only: the capability record named by the retained authority must exist with the retained revision; its stored grant, whatever its lifecycle (revoked and expired included), is narrowed exactly as in decision 2 and must cover the plan. Then `Recorded` is written, which is never wider than the grant the saga last ran under. If the record is absent, its revision differs, or the narrowed grant does not cover the plan, the row gets `UnderivableAtConversion`, its status and ledger are kept, and the tool lists the saga id and reason in its report and exits successfully. Terminal sagas get `UnderivableAtConversion` without a report. Nothing is dropped. A saga marked this way runs forward under live authority as any other; it can never compensate, and an authorised cancel ends it as `AbortedUncompensated` with its effectful steps left visible in the ledger, or `AbortedClean` when there are none.
11. **Fence, pinning, and migrations.** Compensating commands carry the ADR-0378 fence and pass the same choke point; the atomic drop is unchanged. Compensation runs the pinned command plan, and a non-terminal saga keeps blocking `retire-before` as today. A successor contract that changes or removes the role, a row policy, or the compensating command, with its ADR-0377 acknowledgements, does not change a recorded delegation: in-flight sagas compensate under what they recorded against their pinned bundle.
12. **Specification.** The implementing change adds beside `WF-005`: "`WF-015` A saga MUST durably record at admission the delegation its steps may act under, no wider than the starting capability's grant at that admission. A compensating step for an effectful step the saga has committed MUST be authorised against that recorded delegation and nothing wider, independent of the later state of the starting capability. The recorded delegation MUST NOT authorise a forward step or any command the saga plan does not declare as that step's compensation, and MUST NOT be changed after admission." ADR-0334 decision 5's "every step invocation re-evaluates current capability" then applies to forward steps only.

## Options considered

1. **Recorded delegation:** chosen; compensation authority is fixed when the effects were authorised, bounded to undoing them, and independent of any later principal.
2. **Canceller's capability (as built in `258776637`):** rejected; authority can only narrow, so a saga can reach a state no permitted caller can finish.
3. **Operator takeover:** rejected; it runs tenant data commands under wider, unrelated authority, needs an operator to be present, and breaks the no-wider rule.
4. **Admission-time authority without a recorded delegation:** rejected; reading the capability record later sees its revoked or narrowed grant, not the grant at start, and running unchecked leaves no partition, row-policy, or field bound to enforce.

## Consequences

- Revoking, expiring, or narrowing a capability no longer prevents a saga it started from undoing its committed effects. This is the intended and only weakening of revocation; it is bounded by decision 7.
- A saga can no longer be stranded by cancel; `BlockedAuthority` remains possible only for forward work.
- Release-note entry: upgrading needs one offline `riffdb storage upgrade` run with the node stopped; the new binary refuses an unconverted store and predecessor binaries refuse a converted one. Sagas listed by the conversion report cannot compensate and must be resumed to completion or cancelled as uncompensated.
- Removing a role or row policy in a successor contract does not withdraw delegations already recorded.
- **Out of scope:** forward-step authority; who may cancel or resume; the fence; any change to compensation semantics or to `CompensationFailed` handling; online, lazy, or mixed-version conversion of saga rows; a V1 reader in the server.
- **Open question 1:** Is `AbortedUncompensated` on cancel the wanted end for a converted saga whose delegation could not be derived, and should that cancel be limited to the unscoped full-role orchestrator?
- **Open question 2:** `CompensationFailed` is not terminal. Should a saga that fails compensation by row-policy denial under its own delegation keep blocking `retire-before`?
- **Open question 3:** Should the recorded grant keep `approval_required`, and if so who approves a compensation after the starter is gone?
- **Could not verify by reading:** how provenance and service audit encode the authorizing capability, and so whether decision 8 needs a durable field of its own; whether `CapabilityGrantV1` can express "these commands only" or the narrowing in decision 2 needs the compiler's role closure; whether the row-policy principal binding is derivable from the stored principal id alone; whether tenant or organisation deletion exists and removes saga rows; how export and reimport carry saga rows; whether the worker auto-claims every `Compensating` saga left by cancel; whether `riffdb storage upgrade` can rewrite rows of the installation-campaign table in its existing pass and how it records the V3 receipt for them; whether a capability grant can be widened in place without a revision change (the conversion rule assumes it cannot).

## Standing design tests

- **Interface safety:** no public surface can supply, read back for reuse, widen, or transfer a recorded delegation, or use one for anything but a declared compensation.
- **Scale:** one bounded grant per saga row inside the existing row ceiling; compensation authorization reads the saga row and pinned plan only, with no capability lookup and no scan.

## Checks

- `tests/service/saga_authority_boundary.rs`: revoked, expired, and narrowed starting capability, then cancel, `Compensated`, and `retire-before`; forward step denied after revocation; delegation refused for another command, step, input, tenant, and partition; start refused when the grant does not cover the plan; cancel and resume leave the delegation unchanged.
- `tests/storage_recovery/`: process-level crash coverage during delegated compensation; typed refusal of an unconverted store; predecessor refusal of a converted one.
- `crates/riffdb-cli/tests/`: offline conversion over a fixture store with derivable, underivable, and terminal sagas, including an interrupted and re-run conversion.
- Golden V2 saga fixture, the retained V1 conversion input, and `./scripts/check-version-topology`.
- Policy unit tests for `authorize_saga_compensation` and an architecture test that `SagaCompensationAuthority` has no constructor outside the saga executor.
- `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`.
