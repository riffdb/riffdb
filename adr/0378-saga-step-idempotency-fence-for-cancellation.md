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
requirements: [OUT-001, OUT-002, TXN-042, TXN-044, REC-001, SEC-001, REP-010, WF-013]
packages: [WP-951]
obligations:
  - id: void-first-late-step-applies-nothing
    description: After cancel voids a blocked forward step identity, a step command submitted or queued under that identity resolves as voided, applies no mutation, event, outcome, or provenance, and the saga leaves BlockedAuthority.
    package: WP-951
    proof: cancel_voids_a_blocked_forward_step_and_a_late_submission_applies_nothing
  - id: commit-first-cancel-compensates
    description: When the step commit is ordered before the void, the void writes nothing, returns the stored outcome, and cancel compensates the committed step.
    package: WP-951
    proof: cancel_compensates_when_the_blocked_forward_step_commits_before_the_void
  - id: one-terminal-record-per-identity
    description: A step commit staged in an open commit group and a void of the same identity resolve to exactly one terminal record, whichever the storage gate orders first.
    package: WP-951
    proof: void_and_step_commit_in_one_open_group_resolve_to_exactly_one_terminal_record
  - id: voided-never-replays-as-outcome
    description: A voided identity returns the RequestVoided public error kind on the gRPC, MCP, CLI, and SDK command and outcome-lookup surfaces, and is never reported as a business outcome or with replayed=true.
    package: WP-951
    proof: voided_step_identity_never_replays_as_a_business_outcome
  - id: void-authorization-closed
    description: A void is produced only by a cancel from the saga's owning principal or an unscoped full-role orchestrator in the same tenant, for a BlockedAuthority saga with a durable cancel request and a pending forward invocation; every other caller, tenant, state, and direction is refused and writes nothing.
    package: WP-951
    proof: void_is_refused_outside_an_authorized_blocked_forward_cancel
  - id: saga-identity-unreachable-by-applications
    description: No application, agent, or operator capability can submit a command under a saga delegated actor identity.
    package: WP-951
    proof: application_principal_cannot_reach_a_saga_delegated_idempotency_identity
  - id: crash-between-void-and-saga-transition
    description: A process crash at each point between the cancel request, the void, and the saga transition converges on retry without a second void, a dropped committed step, or a new commit.
    package: WP-951
    proof: crash_between_void_and_saga_cancel_transition_converges_on_retry
  - id: predecessor-refuses-voided-store
    description: The first void raises the reader floor to 3 before its record is durable, a binary below reader 3 then refuses the store, and stores that never voided keep floor and bytes.
    package: WP-951
    proof: predecessor_reader_refuses_a_store_with_a_voided_admission
  - id: follower-applies-void
    description: A follower applies a void receipt atomically with its audit row and, once promoted, still resolves the identity as voided.
    package: WP-951
    proof: follower_applies_a_void_receipt_and_resolves_voided_after_promotion
  - id: void-withheld-in-mixed-version-cluster
    description: While any registered follower negotiates a catalog below the void record, cancel keeps the ADR-0377 behaviour and emits no void.
    package: WP-951
    proof: void_is_withheld_while_a_registered_follower_cannot_read_it
  - id: voided-record-fixture
    description: StoredAdmissionVoidedV1 has a frozen registry entry and golden envelope, and every earlier durable schema keeps its hash.
    package: WP-951
    proof: stored_admission_voided_v1_golden_envelope_round_trips
  - id: blocked-saga-terminates
    description: An authority-blocked saga whose capability is gone reaches a terminal status through cancel and no longer blocks retire-before.
    package: WP-951
    proof: a_blocked_authority_saga_terminates_after_cancel_and_unblocks_retire_before
  - id: worker-completes-voided-cancel
    description: After a restart the saga worker finishes a cancel-requested BlockedAuthority saga whose forward identity is already voided, without a second cancel call and without issuing a void itself.
    package: WP-951
    proof: saga_worker_completes_a_cancel_requested_saga_whose_step_identity_is_voided
  - id: legacy-pending-void-is-lease-fenced
    description: A legacy durable Pending admission is voided only under the exclusive conflict lease of its command and an exact in-transaction match; while a live attempt holds that lease the void writes nothing and cancel stays retryable.
    package: WP-951
    proof: legacy_pending_admission_is_voided_only_when_no_live_attempt_holds_its_conflict_lease
  - id: void-records-outlive-their-pending-invocation
    description: History retention never removes a void record while its saga row still holds the voided invocation.
    package: WP-951
    proof: retention_keeps_a_void_record_while_its_saga_holds_the_invocation
review_triggers:
  - A voided identity is ever replaced, pruned ahead of its saga, or resolved as anything but voided.
  - A void is written for a compensating step, for a saga outside BlockedAuthority, or from an identity supplied by a caller.
  - A void is exposed as its own public operation, or any principal other than the saga owner or an unscoped full-role orchestrator in the same tenant can cause one.
  - A legacy Pending admission is voided without the exclusive conflict lease of its command, or the saga worker issues a void.
  - The reader floor is raised by anything other than the first void, or a void is emitted while a registered follower negotiates below it.
  - A void assigns an application commit sequence, or its record, audit row, and V3 receipt are not one transaction.
  - A step commit path stops rechecking its admission expectation inside the storage transaction.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0378: Saga Step Idempotency Fence For Cancellation

## Context

ADR-0377 decision 6 leaves a `BlockedAuthority` saga in place when cancel finds no outcome under its pending forward invocation, because absence is not final. A saga step is an ordinary fresh command (`CommandExecutionPreparation::new` in `saga_operations.rs`) carrying no saga identity; its admission is fused into its commit (`CommandAdmissionExpectationV1::Vacant`), so a command queued by a superseded executor has no durable trace until it commits. The request deadline is a process-local instant checked only at safe points before the storage transaction, and `PendingStepInvocationV1` persists none. Consequence today: a blocked saga whose capability is gone never terminates and blocks `retire-before`.

Code facts this record relies on, read at `04e26dd34`: every commit candidate rechecks its admission expectation inside the storage transaction (`CommandCandidateAdmission::recheck_admission`); a terminal non-commit record already exists (`StoredExecutionFailedV1`, V3 attribution `CommandExecutionFailure = 33`); a forward step that ends without a commit already moves the saga to `Compensating` or `AbortedClean` with no ledger entry; saga rows are written by a separate writer (`submit_saga_write`) through the same storage gate. Nothing here was executed; the builder must confirm each by test before depending on it. Directive D-001 does not restrict this record: its condition (WP-757, WP-760, WP-772 open) no longer holds, all three being complete, and the record repairs the defect ADR-0377 deferred as first priority, which the directive's exception covers in any case.

## Decision

1. **Void admission (option A).** The commit coordinator gains one operation, `void_admission`, that durably consumes an exact idempotency identity without evaluating a command. In one storage transaction it reads the transaction-current admission state for the identity's lookup candidates and returns `Created` (it wrote the void over a vacant identity, or over a legacy `Pending` row under decision 14), `AlreadyVoided`, `StoredOutcome`, `ExecutionFailed`, `PendingInFlight` (nothing written), or `InputMismatch` (integrity failure, nothing written).
2. **Durable record.** A new closed record `riffdb.storage.v1.StoredAdmissionVoidedV1`, in a new file `proto/riffdb/storage/v1/admission_void_v1.proto`, is stored in the terminal idempotency table under the existing key of the identity. Fields: identity, canonical input hash, executable plan reference, partition key, `AdmissionVoidReasonV1` (`SAGA_CANCELLATION = 1`, closed), saga id, step index, direction (forward only), the saga revision that carried the cancel request, the cancel request id, and the logical time of the void. It wraps no fabricated pending admission and no actor context. No existing message or enum changes; `StoredExecutionFailedV1..V3` and `ExecutionFailureCodeV1` keep their schema hashes.
3. **Closed state.** `StoredAdmissionStateV1`, `AdmissionResultV1`, `CandidateAdmissionResult`, `IdempotencyRecordV1`, `CommandAttemptResolution`, `CoordinatorCommandResult`, and `AuthoritativeOutcomeSnapshot` each gain a `Voided` variant with no wildcard arm, so every reader is forced to decide. A void matches an attempt when the identity is a lookup candidate and plan, input hash, and partition key are equal; any other record under the identity is `InputMismatch` as today.
4. **Late command.** An attempt whose inspection, acquired lookup, or in-transaction `Vacant` recheck finds a void resolves as `Voided`: it is never evaluated or re-evaluated, stages nothing, and assigns no sequence. This is the whole fence; no step commit path gains a new check.
5. **Versioning.** Register durable format writer 3 and binary reader 3. The first void raises the reader floor to 3 automatically, with no operator step, inside the same `void_admission` call: under the exclusive writer order the `.riffdb-format-v2` marker is replaced and synced, then the void transaction commits. The marker is a sidecar file, so the two cannot be one redb transaction; the order guarantees no void is durable below floor 3, and a crash may leave floor 3 with no void. A predecessor binary refuses the store at preflight; if it meets the record anyway its closed dispatcher returns the typed `UnexpectedRecordType` codec error. A store that never voids keeps its floor and every byte (least-sufficient writer).
6. **Changelog V3 and durability.** A void is one Immediate transaction containing the void record, one service-audit row, and one V3 receipt with new attribution `CommandAdmissionVoid = 36` (application delta 0, administration delta at most 1, non-empty). Under Standard it drains the acknowledged journal suffix first, so it is ordered after every journaled command and saga frame; no journal frame kind is added. A predecessor follower rejects tag 36 through the closed `from_tag`. A follower applies record and audit row atomically and validates the envelope. The primary emits no void while any registered follower negotiates a catalog below it (ADR-0353 decision 3).
7. **Sequences and atomicity.** The coordinator's writer lane owns the void. It assigns no application commit sequence, emits no event, outbox intent, outcome, or provenance record, and takes no conflict lease: the storage gate plus the in-transaction recheck arbitrate. The void reads transaction-current state including commits staged in an open group, and is acknowledged only after its own durability, which follows theirs.
8. **Authorization.** There is no public void operation; only `cancel_saga` produces one. The caller must be in the saga's tenant and be either the saga's owning principal (the retained authority's principal id) or an unscoped full-role orchestrator. The saga must be `BlockedAuthority` with `cancel_requested` durable at the revision read and a pending `Forward` invocation. This is the rule `authorize_existing_saga` enforces today, including its requirement that the caller's live capability holds the saga's execution role; nothing is added or relaxed. The identity is derived by the server from the persisted invocation, never from the request. The blocked retained authority is not consulted: a void grants no effect. Compensating steps and every other state are never voided.
9. **Audit.** The audit row names the cancelling principal, request id, ingress, and the step command target; the void record carries the same request id and the saga coordinates. No raw key, input, or capability token is stored outside the existing redacted forms.
10. **Cancel protocol.** (a) Compare-and-swap `cancel_requested` when it is not yet recorded, keeping the invocation (today's behaviour). (b) Call `void_admission`. (c) On `Created` or `AlreadyVoided`: fenced compare-and-swap that drops the invocation and moves to `Compensating` when an earlier effectful step exists, otherwise `AbortedClean`, with a diagnostic naming the void. On `StoredOutcome` or `ExecutionFailed`: keep the invocation and move to `Compensating` so the executor records the stored result (ADR-0377 path). On `PendingInFlight`, a withheld void (decision 6), or any unreadable result: change nothing beyond (a) and return the retryable error. A lost compare-and-swap re-reads and restarts at (a).
11. **Executor.** A lookup or coordinator result of `Voided` for a forward invocation on a saga with `cancel_requested` takes transition (c). `Voided` on a saga without `cancel_requested`, or for a compensating invocation, is an internal integrity failure and changes nothing. `Voided` is never `Committed`, never a ledger entry, never `replayed=true`.
12. **Public error kind.** `proto/riffdb/v1/error.proto` gains `PUBLIC_ERROR_KIND_REQUEST_VOIDED = 15`, stable code string `request_voided`, recovery `RECOVERY_ACTION_CORRECT_REQUEST`, no details payload and no new message. A command or outcome-lookup request that resolves a void returns it on gRPC, MCP, and CLI; it is terminal, not retryable under the same key, and never carries an outcome or `replayed`. `cancel_saga` returns the saga view as today. Regeneration scope: `riffdb-proto` generated code and public schema fixtures, `riffdb-errors` (`PublicErrorKind`, `ApplicationErrorCode`), the gRPC and MCP error mappings, the service DTOs, and the Rust, Go, TypeScript, and Python clients with their error-kind conformance tables. A client built before this change sees an unknown enum value; the handbook compatibility page must say so.
13. **Recovery.** Each crash point is idempotent: after (a) the saga is unchanged apart from the request; after (b) a retried cancel or a resumed executor finds the void and performs (c); the void transaction is all-or-nothing in redb; restart creates no void and no commit. Backup and restore carry the record and the reader floor.

14. **Legacy `Pending` admissions.** A durable `Pending` row under the identity is voidable only when no live attempt can be evaluating it, established as follows. The coordinator derives the command's logical conflict keys from the persisted invocation input and pinned plan and acquires their exclusive lease, bounded by the cancel deadline. `TXN-001` requires every attempt to hold that lease from before evaluation, so holding it proves no attempt in this process is evaluating; a prior process has no attempts after restart, and a fenced former primary cannot commit to this history. Under the lease, one transaction requires the row to equal the invocation's identity, plan, input hash, and partition key and replaces it with the void; an attempt still queued then finds the void at its own lookup. If the lease is not granted in time the result is `PendingInFlight`. A plan whose conflict keys depend on a snapshot read (indexed selection) is not provable this way and stays `PendingInFlight`. "Executor is gone" is never inferred from time, lease expiry on the saga row, or absence of a worker.
15. **Worker completion.** The saga worker, at start-up and in its ordinary bounded pass, selects `BlockedAuthority` sagas with `cancel_requested` and a pending forward invocation through the existing non-terminal index, looks up the identity, and performs transition (c) when it is voided. It never calls `void_admission` and changes nothing for any other lookup result. The pass is bounded per partition like other claims (`WF-013`).
16. **Specification.** The implementing change adds this requirement to `SPEC.md` beside `OUT-001`, in the same change as the code: "`OUT-005` An idempotency identity that was durably voided before any outcome or deterministic execution failure was persisted under it MUST return the typed `RequestVoided` public error on every later request with the same identity and canonical input hash, MUST NOT execute the command, and MUST NOT be reported as an outcome or with `replayed=true`. A void MUST be terminal, MUST NOT replace a persisted outcome or execution failure, and MUST be written only by an operation an accepted decision record names. `OUT-001` applies to identities with a persisted outcome; `OUT-002` is unchanged." This record cites `OUT-001` and `OUT-002` until `OUT-005` is registered.

## Options considered

1. **(A) Void admission:** chosen. The idempotency table is already the single arbiter every commit rechecks inside its transaction, so the fence needs no new check on the commit path and exhaustive matches force every reader to handle it. Cost: one record type, one attribution tag, a reader-floor activation, and one coordinator operation.
2. **(A') A new `ExecutionFailureCode` value on `StoredExecutionFailedV1`:** rejected. It changes the schema hash of three frozen durable messages and a public enum in four SDKs, asserts that an evaluation failed when none ran, and requires fabricating a pending admission with actor and logical time.
3. **(B) Saga-fenced step commit:** rejected. Carrying saga id and fencing token and validating the saga row inside the step commit needs the saga table readable on every commit path variant (serial micro-batch, deferred epoch, detached group) with nothing forcing coverage; it needs cancel to bump the token and then read at a snapshot provably after that bump; it makes a lease takeover reject an in-flight step that commits today; and it crosses the saga and command authority owners that ADR-0354 option 2 kept apart. Unifying the two writers is a larger change than A and touches the hot path for every saga step. It has no durable or wire change, which is its only advantage.
4. **(C1) Coordinator-ordered barrier:** unsound. A superseded executor may not have submitted yet, and attempts wait on conflict leases and retry out of queue order, so no barrier provably follows it.
5. **(C2) Durable admission before queueing:** unsound alone. Absence still precedes a late admission unless the admission is itself fenced, which reduces to B, and it adds a durable write to every step.
6. **(C3) Persisted deadline:** rejected in ADR-0377; a commit can land after its last deadline check.
7. **(C4) Post-evaluation authorizer reads the saga row:** unsound. It runs before the storage transaction and is not atomic with the commit.
8. **(C5) Process-local tombstone with drain of in-flight attempts:** rejected. The guarantee would rest on unpersisted state, on every submission path registering, and on primary fencing after an uncoordinated failover.

## Consequences

- An authority-blocked saga with a pending forward step terminates through cancel and stops blocking `retire-before`.
- A void is irrevocable: the voided forward step can never run, and a saga that has one can only compensate or abort. This is why the cancel request is made durable first.
- After the first void a store cannot be opened by a predecessor binary, and a mixed-version cluster keeps the ADR-0377 behaviour until every registered follower can read the record.
- A crash after the void and before the saga transition is finished by the worker (decision 15), by a retried cancel, or by resume.
- A legacy `Pending` row whose plan uses indexed selection, or whose lease is held, still blocks cancel with a retryable error.
- Clients built before this change see an unknown public error kind for a voided replay.
- **Out of scope:** a public or operator void operation; voiding application-submitted keys; voiding compensating steps; cancel of `BlockedRetryable` or running sagas beyond today's rules; persisting request deadlines; voiding `Pending` rows without the conflict lease; any change to saga row encoding or journal frames; any public Protobuf change beyond the one enum value.
- **Builder must verify (each is unproven and blocks the dependent decision if false):** (1) History retention prunes idempotency rows (`retention.rs`); confirm a void record, which has no commit sequence, is never removed while its saga row holds the invocation, and add that rule if absent. (2) `ActorId` is a free-form string; confirm no capability principal can be named in the `saga:` namespace, and if one can, stop and report, because reserving the prefix changes capability creation. (3) Confirm an Immediate transaction under Standard is ordered after every staged and unpublished command group, not only the acknowledged journal suffix. (4) Confirm every evaluating attempt holds its conflict lease until its terminal write is staged, on the serial, deferred-epoch, and detached-group paths (decision 14 depends on it). (5) Confirm whether the export audit stream needs a redaction rule for the void's audit row.

## Standing design tests

- **Interface safety:** no public surface can void an identity, name the identity to void, void a compensating step, or observe a void as success or as a replayed outcome; the one new public value is an error kind.
- **Scale:** one void is one bounded point transaction with at most eight candidate reads and one audit row; at most one void exists per saga forward step, and the record is bounded by the existing 128 KiB envelope ceiling.

## Checks

- `tests/service/service_end_to_end.rs`: both race orders with explicit hooks at submission, group staging, and the void (no sleeps); authorization negatives; public-surface replay.
- `tests/storage_recovery/`: process-level crash at each point of decision 10; V3 receipt for tag 36; predecessor-reader refusal.
- Replication tests for follower apply, promotion, and mixed-version withholding.
- Public error conformance for `REQUEST_VOIDED` across gRPC, MCP, CLI, and the four clients.
- `crates/riffdb-proto/fixtures/` registry, readable registry, schema inventory, and wire vectors; golden envelope for the new record.
- A deterministic schedule test for `void_admission` against a concurrent commit group in `riffdb-commit`.
- `./scripts/check-version-topology`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`.
