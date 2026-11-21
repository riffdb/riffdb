---
adr: "0378"
title: Saga Step Idempotency Fence For Cancellation
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0377]
amends: []
supersedes: []
requirements: [TXN-042, TXN-044, REC-001, SEC-001, WF-013]
packages: [WP-951]
obligations:
  - id: superseded-step-rejected-without-outcome
    description: A saga step whose carried fencing token differs from the saga row at commit is rejected inside the storage transaction and leaves no outcome, admission, audit, event, or sequence.
    package: WP-951
    proof: superseded_saga_step_is_rejected_at_commit_and_leaves_no_outcome
  - id: redrive-after-rejection
    description: After a rejection the next claimant re-drives the step under the same idempotency identity and it commits normally.
    package: WP-951
    proof: new_claimant_redrives_a_rejected_saga_step_under_the_same_identity
  - id: drop-first-late-step-cannot-commit
    description: After cancel drops a blocked forward step, a step command queued or submitted under that identity cannot commit, and the saga leaves BlockedAuthority.
    package: WP-951
    proof: cancel_drops_a_blocked_forward_step_and_a_late_submission_cannot_commit
  - id: commit-first-cancel-compensates
    description: When the step commit is ordered before the drop, the drop writes nothing and cancel compensates the committed step.
    package: WP-951
    proof: cancel_compensates_when_the_blocked_forward_step_commits_before_the_drop
  - id: drop-sees-unacknowledged-group
    description: The drop precondition observes a step staged in a commit group that is applied but not yet acknowledged durable.
    package: WP-951
    proof: cancel_drop_sees_a_step_staged_in_an_unacknowledged_commit_group
  - id: resume-racing-cancel
    description: A resume that moves the saga between cancel's read and its drop makes the drop lose its compare-and-swap; no resubmitted step is dropped.
    package: WP-951
    proof: resume_racing_cancel_never_drops_a_resubmitted_step
  - id: saga-namespace-reserved
    description: A principal id in the saga namespace is refused at capability creation and at authentication, for new and existing capabilities.
    package: WP-951
    proof: saga_namespace_principal_is_refused_at_capability_creation_and_authentication
  - id: unfenced-saga-identity-refused
    description: A commit whose idempotency identity names a saga delegated actor and carries no fence is refused inside the storage transaction.
    package: WP-951
    proof: unfenced_commit_under_a_saga_identity_is_refused
  - id: crash-around-drop
    description: A process crash before, during, and after the drop transition converges on restart without a dropped committed step or a new commit.
    package: WP-951
    proof: crash_around_cancel_drop_converges_without_a_dropped_committed_step
  - id: blocked-saga-terminates
    description: An authority-blocked saga whose capability is gone reaches a terminal status through cancel and no longer blocks retire-before.
    package: WP-951
    proof: a_blocked_authority_saga_terminates_after_cancel_and_unblocks_retire_before
review_triggers:
  - A saga step is committed on any path that does not check its fence inside the storage transaction that stages it.
  - The fence is checked outside the mutation-gate lease that stages the step, or against a published rather than transaction-current saga row.
  - Cancel drops a pending step by any transition other than the atomic drop with its admission precondition.
  - A principal id in the saga namespace is admitted at capability creation or authentication.
  - The fence, or anything added by this record, becomes durable bytes, a wire field, or a changelog attribution.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0378: Saga Step Idempotency Fence For Cancellation

## Context

ADR-0377 decision 6 leaves a `BlockedAuthority` saga in place when cancel finds no outcome under its pending forward invocation, because absence is not final: a saga step is an ordinary fresh command (`CommandExecutionPreparation::new`, `saga_operations.rs:2347`) carrying no saga identity, its admission is fused into its commit, and a command queued by a superseded executor has no durable trace. The saga therefore never terminates and blocks `retire-before`. An earlier draft of this record proposed a durable "void" record under the step identity (option A below). Independent review challenged that choice; this revision re-derives it from code and recommends the saga-fenced commit (option B) instead. Directive D-001 does not restrict this record: WP-757, WP-760, and WP-772 are complete, and the record repairs the defect ADR-0377 deferred as first priority.

Code facts read at `04e26dd34`, none executed. (1) Every command commit passes one choke point: `finish_bound_command_candidate` calls `recheck_admission` (`riffdb-commit/src/command_validation.rs:166`; `riffdb-storage-redb/src/application.rs:1550`), which holds the `CommitIntent` and reads through `BatchCore.access`, a `RedbWriteAccess`. (2) The saga writer uses the same access type on the same database and reads its row with `access.read_command_value(SAGA_TABLE, id)` (`saga.rs:825`); the command batch can issue the identical read. (3) Every write access acquires the one `mutation_gate` (`store.rs:6257`, `6447`, `6520`), so saga writes and command batches are totally ordered, and a new access chains from the private applied-but-unpublished composite frontier (`store.rs:7946`). (4) Claim (`saga.rs:878`), resume of a parked saga (`saga_operations.rs:868`), and every cancel attempt (`saga_operations.rs:665`) advance the saga fencing token; prepare and advance keep it. (5) `CommitIntent` and its `CommandAdmissionExpectationV1` are in-memory values (`riffdb-storage-api/src/command.rs:1255`). (6) `ActorId` validates only length (`ids.rs:1213`), `CreateCapabilityRequest.principal_id` is a free string (`admin.proto:383`), no `saga:` reservation exists, and the step key is a public function of the saga id (`saga.rs:1425`).

## Decision

1. **Fence carried by the step (option B).** The saga step authorization carries `SagaStepFence { saga_id, fencing_token, step_index, direction }`, taken from the saga row the executor read. `CommandExecutionPreparation` derives the fence from that authorization, so a saga step cannot be prepared without it, and copies it into the in-memory `CommitIntent` beside the admission expectation. It is never encoded.
2. **Check at the choke point.** `recheck_admission` reads the transaction-current saga row before the admission recheck when the intent carries a fence. The candidate proceeds only if the row exists, its fencing token equals the carried token, and its pending invocation has the carried step index and direction. Otherwise it returns a new closed arm `CandidateAdmissionResult::SagaFenceSuperseded`, which abandons the candidate with nothing staged. Both expectation classes (`Vacant` and `ExistingPending`) take the check.
3. **Rejection is non-terminal.** A superseded attempt writes no outcome, no pending admission, no audit row, and assigns no sequence. The coordinator reports a new non-terminal `CommandExecutionErrorKind::SagaStepSuperseded`. The executor that receives it stops driving the saga and changes nothing; its own advance would lose the fenced compare-and-swap anyway. Whoever holds the current token re-drives the invocation under the same idempotency identity, which is still vacant.
4. **Mandatory for saga identities.** A commit intent whose idempotency identity principal is in the saga namespace and carries no fence is refused at the same point as an integrity failure. No caller outside the saga executor can construct a fence.
5. **Atomic drop.** The saga writer gains one request, `DropPendingIfNoTerminal`, executed in its ordinary batch under the mutation gate: compare the expected revision; read the transaction-current admission state for the pending identity's lookup candidates with the existing `read_admission`; if a `StoredOutcome` or `ExecutionFailed` exists, write nothing and return it; otherwise write the next row with the fencing token advanced, the invocation dropped, and status `Compensating` when an earlier effectful step exists, else `AbortedClean`. A legacy `Pending` row does not block the drop, because its attempt must pass decision 2.
6. **Cancel.** For a `BlockedAuthority` saga with a pending `Forward` invocation, cancel issues `DropPendingIfNoTerminal` in place of today's lookup-then-swap. Dropped: the saga proceeds to compensation or `AbortedClean`. Terminal returned: keep the invocation and move to `Compensating` so the executor records the stored result (the ADR-0377 path). Revision conflict: re-read, re-authorize, retry. Storage error: retryable, nothing changed. Compensating invocations and other states keep ADR-0377 behaviour.
7. **Ordering argument.** The gate totally orders the step's batch and the drop. Step first: its outcome is staged in the frontier the drop's access chains from, so the drop returns the terminal and writes nothing. Drop first: the step's later recheck reads a row with a different token and no matching invocation, and is rejected. A step cannot pass the check before the drop and stage after it, because check and stage happen under one gate lease held by the batch. A resume between cancel's read and its drop changes the revision, so the drop conflicts.
8. **Namespace reservation.** The `saga:` prefix is reserved for delegated saga actors. `CreateCapability` (normal and bootstrap) rejects a `principal_id` with that prefix as a validation error. Authentication denies any stored capability whose principal has the prefix and reports it once per capability per process; such a capability must be revoked and re-issued under another name. Without this, a holder of capability-administration authority can name a principal after a saga actor in the tenant and, with a grant on the step command, pre-commit a step out of order (the saga adopts it as its own) or poison it with different input (the saga step then fails with key reuse and the saga cannot advance).
9. **Authorization.** Cancel keeps the ADR-0377 rule unchanged: same tenant, the saga's execution role under the caller's live capability, and owning principal or unscoped full-role orchestrator. No new authority exists; the drop grants no effect.
10. **Nothing durable changes.** No record, proto message or enum, journal frame, changelog attribution, format writer, reader floor, public error kind, or SDK changes. Followers, backup, restore, and export are untouched. A rolling upgrade has no ordering constraint: an in-memory attempt does not survive the restart that installs the new binary.

## Options considered

1. **(B) Saga-fenced step commit with atomic drop:** chosen. The saga row is readable at the single commit choke point through the access the batch already holds, ordering with the saga writer is total, and the token already advances on claim, resume, and cancel. It adds one point read per saga step and no durable or public surface.
2. **(A) Void admission:** documented alternative, not chosen. A terminal `StoredAdmissionVoidedV1` under the identity is also sound (the same choke point rechecks `Vacant`), but costs a durable record, a V3 attribution, a reader-floor activation that cannot share the void's transaction (the marker is a sidecar file), follower withholding that cannot be enforced (the negotiated version exists only per live stream), a guard on saga state that is check-then-act unless the void transaction also validates the saga revision, about ten more reader sites, and a public error kind no legitimate caller can reach once decision 8 holds. Choose A only if a fence must outlive the saga row.
3. **(B') Token bump, then published read, then drop:** rejected; it depends on the published read being ordered after the bump. Decision 5 removes that dependency.
4. **(C) Ordered barrier, durable pre-admission, persisted deadline, post-evaluation saga check, process-local tombstone:** each unsound or resting on unpersisted state, as argued in ADR-0377 option 2 and in review.

## Consequences

- An authority-blocked saga with a pending forward step terminates through one cancel call and stops blocking `retire-before`.
- A step in flight when its saga's token advances is now rejected and re-driven instead of committing and being adopted later. This includes a cancel of a running saga, which advances the token today: the step is re-driven by the next claimant and then compensated.
- `CreateCapability` gains one validation rule and authentication one denial; both are user-visible and need handbook text. Existing capabilities named in the namespace stop authenticating.
- Deterministic-failure terminalisation is not fenced: a superseded attempt may still record `ExecutionFailed`, which has no effect and is what the re-drive would compute.
- **Maintainer answers given for design A that are now moot:** the new public error kind and proposed `OUT-005` (no voided replay exists); the automatic reader floor (no format change); voiding orphaned `Pending` admissions (a `Pending` row no longer blocks the drop); worker completion of a voided cancel (the drop is one transition with no intermediate state). The authorization answer stands as decision 9.
- **Out of scope:** any durable or wire change; fencing ordinary commands; dropping compensating invocations; changing when cancel, claim, or resume advance the token; removing the legacy `Pending` admission path.
- **Builder must verify (stop and report if false):** (1) on the serial micro-batch, deferred-epoch, and detached-group paths the gate lease is held from `recheck_admission` until the candidate is staged or abandoned; (2) a write access begun after a sealed, unacknowledged epoch reads that epoch's rows, in both commit profiles; (3) the public execute and outcome-lookup paths bind the idempotency identity to the caller's own principal id, so decision 8 closes every external route; (4) the fused start audit of a rejected fresh attempt is never written.
- **Open question 1:** Is denying existing `saga:`-named capabilities at authentication acceptable, or is a start-up refusal or a migration wanted?
- **Open question 2:** Is rejecting and re-driving the in-flight step of a running saga on cancel acceptable, or should cancel stop advancing the token for a saga that is not parked (a change to ADR-0377 behaviour)?
- **Open question 3:** Decision 4 keys on the `saga:` prefix inside storage. Is a string-prefix rule acceptable there, or should the identity carry a typed actor class (a larger change)?

## Standing design tests

- **Interface safety:** no public surface can supply, omit, or forge a fence, name a saga actor as a principal, or drop a step whose outcome exists.
- **Scale:** one extra point read per saga step commit and at most eight candidate reads per drop; no scan, no retained state, no new durable row.

## Checks

- `tests/service/service_end_to_end.rs`: both race orders, the unacknowledged-group case, resume racing cancel, and re-drive, using explicit hooks at submission, staging, and the drop (no sleeps), under production-default durability.
- `tests/storage_recovery/`: process-level crash before, during, and after the drop.
- Capability creation and authentication negatives for the reserved namespace on gRPC, MCP, and CLI.
- A deterministic schedule test in `riffdb-commit` for the fence against a concurrent saga write.
- `./scripts/check-generated` shows no durable fixture or generated client changed.
- `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`.
