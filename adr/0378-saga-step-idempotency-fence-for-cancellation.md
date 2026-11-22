---
adr: "0378"
title: Saga Step Idempotency Fence For Cancellation
status: accepted
tier: guarantee
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840'
requires: [ADR-0377]
amends: [ADR-0334, ADR-0377]
supersedes: []
requirements: [TXN-042, TXN-044, REC-001, SEC-001, WF-013]
packages: [WP-951]
obligations:
  - id: superseded-step-rejected-without-outcome
    description: A saga step whose carried fence differs from the saga row at commit is rejected inside the storage transaction on the commit lane, and leaves no outcome, admission, audit, event, or sequence.
    package: WP-951
    proof: superseded_saga_step_is_rejected_at_commit_and_leaves_no_outcome
  - id: superseded-step-failure-lane-rejected
    description: A superseded saga step cannot make its idempotency identity terminal as ExecutionFailed; the execution-failure lane takes the same fence check and records nothing.
    package: WP-951
    proof: superseded_saga_step_cannot_terminalise_its_identity_as_execution_failed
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
    description: A principal id in the saga namespace is refused at capability creation (gRPC and CLI; MCP exposes no capability creation) and a stored capability named in it never authenticates.
    package: WP-951
    proof: saga_namespace_principal_is_refused_at_capability_creation_and_authentication
  - id: saga-namespace-stdio-mcp-refused
    description: A stored capability whose principal is in the saga namespace never authenticates over stdio MCP.
    package: WP-951
    proof: stdio_mcp_never_authenticates_a_stored_saga_namespace_capability
  - id: unfenced-saga-identity-refused
    description: A commit whose idempotency identity names a saga delegated actor and carries no fence is refused inside the storage transaction as an integrity failure.
    package: WP-951
    proof: unfenced_commit_under_a_saga_identity_is_refused
  - id: crash-around-drop
    description: A process crash before, during, and after the drop transition converges on restart without a dropped committed step or a new commit.
    package: WP-951
    proof: crash_around_cancel_drop_converges_without_a_dropped_committed_step
  - id: blocked-saga-terminates
    description: An authority-blocked saga whose pending forward step is dropped and whose remaining compensation is authorised, including through the cancel rebinding of decision 9, reaches a terminal status and no longer blocks retire-before.
    package: WP-951
    proof: a_blocked_authority_saga_terminates_after_cancel_and_unblocks_retire_before
review_triggers:
  - A saga step is committed on any path that does not check its fence inside the storage transaction that stages it.
  - The fence is checked outside the mutation-gate lease that stages the step, or against a published rather than transaction-current saga row.
  - Cancel drops a pending step by any transition other than the atomic drop with its admission precondition.
  - The execution-failure lane writes a terminal record for a saga step without the fence check.
  - A principal id in the saga namespace is admitted at capability creation or authentication.
  - The fence, or anything added by this record, becomes durable bytes, a wire field, or a changelog attribution.
  - Cancel rebinds retained authority to a capability that is not a grant_subset of the retained grant with the retained actor kind and audience.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0378: Saga Step Idempotency Fence For Cancellation

## Context

ADR-0377 decision 6, as first drafted, left a `BlockedAuthority` saga in place when cancel found no outcome under its pending forward invocation, because absence is not final: a saga step was an ordinary fresh command (`CommandExecutionPreparation::new`) carrying no saga identity, its admission is fused into its commit, and a command queued by a superseded executor has no durable trace. The saga therefore never terminated and blocked `retire-before`. This record replaces ADR-0377 decision 6 for a pending `Forward` invocation of a `BlockedAuthority` saga, and adds the atomic drop as a resolution of an in-flight invocation under ADR-0334. An earlier draft of this record proposed a durable "void" record under the step identity (option A below). Independent review challenged that choice; the record was re-derived from code and chose the saga-fenced commit (option B), which is now built (`ed8ee53c7`, `a2efe740c`, `7a8b9a34f`); this revision corrects the text to the code as built. Directive D-001 does not restrict this record: WP-757, WP-760, and WP-772 are complete, and the record repairs the defect ADR-0377 deferred as first priority.

Code facts read at `04e26dd34`, before this record was built, none executed; line numbers are as of that commit, and fact (6) describes the code before decision 8's reservation existed. (1) Every command commit passes one choke point: `finish_bound_command_candidate` calls `recheck_admission` (`riffdb-commit/src/command_validation.rs:166`; `riffdb-storage-redb/src/application.rs:1550`), which holds the `CommitIntent` and reads through `BatchCore.access`, a `RedbWriteAccess`. (2) The saga writer uses the same access type on the same database and reads its row with `access.read_command_value(SAGA_TABLE, id)` (`saga.rs:825`); the command batch can issue the identical read. (3) Every write access acquires the one `mutation_gate` (`store.rs:6257`, `6447`, `6520`), so saga writes and command batches are totally ordered, and a new access chains from the private applied-but-unpublished composite frontier (`store.rs:7946`). (4) The storage claim of due sagas, the service single-saga claim (`try_claim_single_saga`), resume of a parked saga, and every cancel attempt advance the saga fencing token; prepare and advance keep it. (5) `CommitIntent` and its `CommandAdmissionExpectationV1` are in-memory values (`riffdb-storage-api/src/command.rs:1255`). (6) `ActorId` validates only length (`ids.rs:1213`), `CreateCapabilityRequest.principal_id` is a free string (`admin.proto:383`), no `saga:` reservation exists, and the step key is a public function of the saga id (`saga.rs:1425`).

## Decision

1. **Fence carried by the step (option B).** The saga step authorization carries `SagaStepFence { saga_id, fencing_token, step_index, direction }`, taken from the saga row the executor read. `CommandExecutionPreparation` derives the fence from that authorization, so a saga step cannot be prepared without it, and copies it into the in-memory `CommitIntent` beside the admission expectation. It is never encoded.
2. **Check at the choke point.** `recheck_admission` reads the transaction-current saga row through the batch's own write access, before either admission expectation is rechecked, when the intent carries a fence. The candidate proceeds only if the row exists, its fencing token equals the carried token, its pending invocation has the carried step index and direction, and the row's delegated actor equals the commit's principal. Otherwise it returns the closed arm `CandidateAdmissionResult::SagaFenceSuperseded`, which abandons the candidate with nothing staged. The execution-failure lane takes the same check before its transition (`ExecutionFailureAdmissionResult::SagaFenceSuperseded`), so a superseded executor cannot make a step identity terminal as `ExecutionFailed` either.
3. **Rejection is non-terminal and internal.** A superseded attempt writes no outcome, no pending admission, no audit row, and assigns no sequence. The coordinator reports `CommandExecutionErrorKind::SagaStepSuperseded`, a Rust-internal kind of `riffdb-commit`. It is not in any `riffdb.v1` message, maps to no `PublicErrorKind`, and no gRPC, MCP, CLI, or SDK caller can receive it: only the saga executor submits fenced commands, and it maps the kind to "stop driving, change nothing". The one operator-visible trace is the commit failure-kind telemetry label `saga_step_superseded` (metrics and tracing). Whoever holds the current token re-drives the invocation under the same idempotency identity, which is still vacant.
4. **Mandatory for saga identities.** A commit intent or failure transition whose idempotency identity principal is in the saga namespace and carries no fence returns `UnfencedSagaIdentity` at the same point and is handled as the coordinator's integrity failure, like a missing admission, which stops the coordinator. A fence carried under a principal outside the saga namespace is the same integrity failure. After decision 8 no external caller can reach this; it guards against an internal path that forgets the fence.
5. **Atomic drop.** The saga writer gains one request, `DropPendingIfNoTerminal` (`drop_pending_saga_step_if_no_terminal`), executed in its ordinary batch under the mutation gate. Before the batch, the replacement must have a higher revision than the expected one, no pending step, and status `Compensating` or `AbortedClean`, else the call fails as an invariant violation and nothing is submitted. In the transaction, on the current row: the revision equals the expected one; the replacement's revision and fencing token are higher than the row's; the status is `BlockedAuthority`; lineage and saga plan hash are unchanged; the pending invocation is `Forward`, the saga's database and environment and the invocation's tenant, delegated actor, lineage, and command equal the scope of the supplied lookup candidates. Any failure returns `Conflict` with the current row (without one when the saga is gone) and writes nothing. Then the admission state of each candidate (at most eight) is read: a `StoredOutcome` or `ExecutionFailed` returns `TerminalOutcomeExists`, which carries no payload, and writes nothing; otherwise the replacement is written and `Dropped` returns it. A legacy `Pending` row does not block the drop, because its attempt must pass decision 2.
6. **Cancel.** For a `BlockedAuthority` saga with a pending `Forward` invocation, cancel issues the drop in place of the earlier lookup-then-swap. `Dropped`: the saga proceeds to `Compensating`, or `AbortedClean` when no earlier effectful step exists. `TerminalOutcomeExists`: cancel keeps the invocation and moves to `Compensating`, and the executor reads and records the stored result itself. `Conflict`: re-read, re-authorize, retry (at most eight attempts). Storage error: retryable, nothing changed. A compensating invocation, or a saga in any other non-terminal state, is never dropped: cancel records `cancel_requested`, keeps any pending invocation, and compensation starts once it resolves (ADR-0334). Every accepted cancel advances the fencing token, including on a running saga; an in-flight step of that saga is superseded under decision 2, writes nothing, and is re-driven by the next claimant and then compensated. This stays as built by maintainer decision.
7. **Ordering argument.** The gate totally orders the step's batch and the drop. Step first: its outcome is staged in the frontier the drop's access chains from, so the drop returns the terminal and writes nothing. Drop first: the step's later recheck reads a row with a different token and no matching invocation, and is rejected. A step cannot pass the check before the drop and stage after it, because check and stage happen under one gate lease held by the batch. A resume between cancel's read and its drop changes the revision, so the drop conflicts.
8. **Namespace reservation.** The `saga:` prefix is reserved for delegated saga actors. `CreateCapability` (normal and bootstrap) rejects a `principal_id` with that prefix as a validation error. Authentication returns `Unauthenticated` for any stored capability whose principal has the prefix; there is no migration, and such a capability must be revoked and re-issued under another name. The denial is reported as the telemetry rejection `ReservedPrincipalNamespace`, which carries no capability id, once per capability for at most 256 distinct capabilities per process; later ones are denied without a report. Without the reservation, a holder of capability-administration authority can name a principal after a saga actor in the tenant and, with a grant on the step command, pre-commit a step out of order (the saga adopts it as its own) or poison it with different input (the saga step then fails with key reuse and the saga cannot advance).
9. **Authorization.** Who may cancel is unchanged by this record: same tenant, the saga's execution role under the caller's live capability, and owning principal or unscoped full-role orchestrator. The drop grants no effect. Cancel also replaces the retained authority, in any non-terminal state other than `CompensationFailed`, when the caller presents the same capability (refreshed from the caller's live principal) or a different one that is a `riffdb_policy::grant_subset` of the retained grant with the retained actor kind and an audience set containing the retained audience; the replacement keeps the retained actor kind and audience. A wider canceller, or one whose capability or the retained one cannot be read as present, still cancels but leaves the retained authority unchanged, so authority never widens. This rule was a maintainer decision under WP-951 (`258776637`); proposed ADR-0381 would replace it with per-step pinned compensation authority.
10. **Nothing durable changes.** No record, proto message or enum, journal frame, changelog attribution, format writer, reader floor, public error kind, or SDK changes. Followers, backup, restore, and export are untouched. No upgrade accommodation is designed: an in-memory attempt does not survive a restart, and breaking changes need no clean path before 1.0.0.

## Options considered

1. **(B) Saga-fenced step commit with atomic drop:** chosen. The saga row is readable at the single commit choke point through the access the batch already holds, ordering with the saga writer is total, and the token already advances on claim, resume, and cancel. It adds one point read per saga step and no durable or public surface.
2. **(A) Void admission:** documented alternative, not chosen. A terminal `StoredAdmissionVoidedV1` under the identity is also sound (the same choke point rechecks `Vacant`), but costs a durable record, a V3 attribution, a reader-floor activation that cannot share the void's transaction (the marker is a sidecar file), follower withholding that cannot be enforced (the negotiated version exists only per live stream), a guard on saga state that is check-then-act unless the void transaction also validates the saga revision, about ten more reader sites, and a public error kind no legitimate caller can reach once decision 8 holds. Choose A only if a fence must outlive the saga row.
3. **(B') Token bump, then published read, then drop:** rejected; it depends on the published read being ordered after the bump. Decision 5 removes that dependency.
4. **(C) Ordered barrier, durable pre-admission, persisted deadline, post-evaluation saga check, process-local tombstone:** each unsound or resting on unpersisted state, as argued in ADR-0377 option 2 and in review.

## Consequences

- Cancel can always remove a blocked pending forward step. Whether the saga then terminates depends on compensation: a saga with earlier effectful steps still needs each compensating step authorised, and cancel alone does not guarantee that. Compensation runs under the authority decision 9 leaves, until proposed ADR-0381 replaces that rule.
- A step in flight when its saga's token advances is now rejected and re-driven instead of committing and being adopted later. This includes a cancel of a running saga (decision 6).
- `CreateCapability` gains one validation rule and authentication one denial; both are user-visible and documented in `docs/security.md`. Existing capabilities named in the namespace stop authenticating; this break is stated in the release notes and has no migration.
- Deterministic-failure terminalisation is fenced (`7a8b9a34f`): a superseded attempt records nothing, and the re-drive computes the failure itself.
- **Maintainer answers given for design A that are moot:** the new public error kind and proposed `OUT-005`; the automatic reader floor; voiding orphaned `Pending` admissions; worker completion of a voided cancel.
- **Out of scope:** any durable or wire change; fencing ordinary commands; dropping compensating invocations; changing when cancel, claim, or resume advance the token; removing the legacy `Pending` admission path.
- **Verified by the built tests rather than by reading:** the gate is held from the fence check to staging; a later write access reads an applied but unacknowledged group and saga write; a rejected attempt leaves no trace.
- The cancel rebinding of decision 9 is what lets a saga whose own capability was revoked or expired terminate through one cancel by a no-wider capability; the `blocked-saga-terminates` proof relies on it.

## Standing design tests

- **Interface safety:** no public surface can supply, omit, or forge a fence, name a saga actor as a principal, or drop a step whose outcome exists.
- **Scale:** one extra point read per saga step commit and at most eight candidate reads per drop; no scan, no retained state, no new durable row.

## Checks

- `tests/storage_recovery/v3_saga_step_fence.rs`: fence rejection on the commit lane and the execution-failure lane, re-drive, unfenced identity, both drop orders, the unacknowledged-group and unacknowledged-saga-write cases, drop losing to resume, a retryable failed drop, and process-level crashes around the drop in both commit profiles.
- `tests/service/saga_authority_boundary.rs`: cancel dropping a blocked forward step with a late submission, commit-before-drop compensation, and resume racing cancel, at the public service boundary with explicit barriers; cancel rebinding to a no-wider canceller, a narrower canceller, a wider canceller leaving authority unchanged, and a canceller that cannot compensate.
- `tests/service/saga_namespace_boundary.rs`: creation refusal on gRPC and CLI and the stored capability that never authenticates. MCP exposes no capability creation; a stored capability in the namespace is also refused over stdio MCP.
- `tests/service/multi_version_coexistence.rs`: the blocked saga that terminates and unblocks `retire-before`.
- `crates/riffdb-server/src/saga_worker_tests.rs`: the coordinator schedule for a superseded executor's step and the claimant's re-drive, and cancel dropping without reading the outcome.
- `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`.
