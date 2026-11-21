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
requirements: [TXN-042, TXN-044, REC-001, SEC-001, REP-010, WF-013]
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
    description: A voided identity is never reported as a business outcome or with replayed=true on the command, outcome-lookup, saga, MCP, or CLI surfaces.
    package: WP-951
    proof: voided_step_identity_never_replays_as_a_business_outcome
  - id: void-authorization-closed
    description: A void is produced only by an authorized cancel of a BlockedAuthority saga with a pending forward invocation and a durable cancel request; every other state, direction, and caller is refused and writes nothing.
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
    description: A binary below reader 3 refuses to open a store whose reader floor was raised for a void, and stores that never voided keep floor and bytes.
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
review_triggers:
  - A voided identity is ever replaced, pruned ahead of its saga, or resolved as anything but voided.
  - A void is written for a compensating step, for a saga outside BlockedAuthority, or from an identity supplied by a caller.
  - A void is exposed as its own public operation, or any principal other than the cancel caller's authorization path can cause one.
  - A void assigns an application commit sequence, or its record, audit row, and V3 receipt are not one transaction.
  - A step commit path stops rechecking its admission expectation inside the storage transaction.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0378: Saga Step Idempotency Fence For Cancellation

## Context

ADR-0377 decision 6 leaves a `BlockedAuthority` saga in place when cancel finds no outcome under its pending forward invocation, because absence is not final. A saga step is an ordinary fresh command (`CommandExecutionPreparation::new` in `saga_operations.rs`) carrying no saga identity; its admission is fused into its commit (`CommandAdmissionExpectationV1::Vacant`), so a command queued by a superseded executor has no durable trace until it commits. The request deadline is a process-local instant checked only at safe points before the storage transaction, and `PendingStepInvocationV1` persists none. Consequence today: a blocked saga whose capability is gone never terminates and blocks `retire-before`.

Code facts this record relies on, read at `04e26dd34`: every commit candidate rechecks its admission expectation inside the storage transaction (`CommandCandidateAdmission::recheck_admission`); a terminal non-commit record already exists (`StoredExecutionFailedV1`, V3 attribution `CommandExecutionFailure = 33`); a forward step that ends without a commit already moves the saga to `Compensating` or `AbortedClean` with no ledger entry; saga rows are written by a separate writer (`submit_saga_write`) through the same storage gate. Nothing here was executed; the builder must confirm each by test before depending on it.

## Decision

1. **Void admission (option A).** The commit coordinator gains one operation, `void_admission`, that durably consumes an exact idempotency identity without evaluating a command. In one storage transaction it reads the transaction-current admission state for the identity's lookup candidates and returns `Created` (vacant: it wrote the void), `AlreadyVoided`, `StoredOutcome`, `ExecutionFailed`, `PendingInFlight` (a legacy durable `Pending` row: nothing written), or `InputMismatch` (integrity failure, nothing written).
2. **Durable record.** A new closed record `riffdb.storage.v1.StoredAdmissionVoidedV1`, in a new file `proto/riffdb/storage/v1/admission_void_v1.proto`, is stored in the terminal idempotency table under the existing key of the identity. Fields: identity, canonical input hash, executable plan reference, partition key, `AdmissionVoidReasonV1` (`SAGA_CANCELLATION = 1`, closed), saga id, step index, direction (forward only), the saga revision that carried the cancel request, the cancel request id, and the logical time of the void. It wraps no fabricated pending admission and no actor context. No existing message or enum changes; `StoredExecutionFailedV1..V3` and `ExecutionFailureCodeV1` keep their schema hashes.
3. **Closed state.** `StoredAdmissionStateV1`, `AdmissionResultV1`, `CandidateAdmissionResult`, `IdempotencyRecordV1`, `CommandAttemptResolution`, `CoordinatorCommandResult`, and `AuthoritativeOutcomeSnapshot` each gain a `Voided` variant with no wildcard arm, so every reader is forced to decide. A void matches an attempt when the identity is a lookup candidate and plan, input hash, and partition key are equal; any other record under the identity is `InputMismatch` as today.
4. **Late command.** An attempt whose inspection, acquired lookup, or in-transaction `Vacant` recheck finds a void resolves as `Voided`: it is never evaluated or re-evaluated, stages nothing, and assigns no sequence. This is the whole fence; no step commit path gains a new check.
5. **Versioning.** Register durable format writer 3 and binary reader 3. The reader floor stays where it is until the first void: before emitting it, under the exclusive writer order, the format marker is replaced and synced with reader floor 3 (the ADR-0354 activation pattern). A crash may leave floor 3 with no void. A predecessor binary refuses the store at preflight; if it meets the record anyway its closed dispatcher returns the typed `UnexpectedRecordType` codec error. A store that never voids keeps its floor and every byte (least-sufficient writer).
6. **Changelog V3 and durability.** A void is one Immediate transaction containing the void record, one service-audit row, and one V3 receipt with new attribution `CommandAdmissionVoid = 36` (application delta 0, administration delta at most 1, non-empty). Under Standard it drains the acknowledged journal suffix first, so it is ordered after every journaled command and saga frame; no journal frame kind is added. A predecessor follower rejects tag 36 through the closed `from_tag`. A follower applies record and audit row atomically and validates the envelope. The primary emits no void while any registered follower negotiates a catalog below it (ADR-0353 decision 3).
7. **Sequences and atomicity.** The coordinator's writer lane owns the void. It assigns no application commit sequence, emits no event, outbox intent, outcome, or provenance record, and takes no conflict lease: the storage gate plus the in-transaction recheck arbitrate. The void reads transaction-current state including commits staged in an open group, and is acknowledged only after its own durability, which follows theirs.
8. **Authorization.** There is no public void operation. Only `cancel_saga` produces one, after its existing checks (same tenant, the saga's execution role under the caller's live capability, and owner principal or unscoped full-role orchestrator) and only when the saga is `BlockedAuthority`, the pending invocation is `Forward`, and the revision read already carries `cancel_requested`. The identity is derived by the server from the persisted invocation, never from the request. The saga's blocked retained authority is neither needed nor consulted: a void grants no effect. Compensating steps and every other state are never voided.
9. **Audit.** The audit row names the cancelling principal, request id, ingress, and the step command target; the void record carries the same request id and the saga coordinates. No raw key, input, or capability token is stored outside the existing redacted forms.
10. **Cancel protocol.** (a) Compare-and-swap `cancel_requested` when it is not yet recorded, keeping the invocation (today's behaviour). (b) Call `void_admission`. (c) On `Created` or `AlreadyVoided`: fenced compare-and-swap that drops the invocation and moves to `Compensating` when an earlier effectful step exists, otherwise `AbortedClean`, with a diagnostic naming the void. On `StoredOutcome` or `ExecutionFailed`: keep the invocation and move to `Compensating` so the executor records the stored result (ADR-0377 path). On `PendingInFlight` or any unreadable result: change nothing and return the retryable error. A lost compare-and-swap re-reads and restarts at (a).
11. **Executor.** A lookup or coordinator result of `Voided` for a forward invocation on a saga with `cancel_requested` takes transition (c). `Voided` on a saga without `cancel_requested`, or for a compensating invocation, is an internal integrity failure and changes nothing. `Voided` is never `Committed`, never a ledger entry, never `replayed=true`.
12. **Public surfaces.** No `riffdb.v1` message, enum, or RPC changes and no SDK is regenerated. `cancel_saga` returns the saga view as today. If a command or outcome-lookup request ever resolves a void it returns `PUBLIC_ERROR_KIND_IDEMPOTENCY_KEY_REUSE` with recovery `CORRECT_REQUEST` and a distinct stable code string (**design choice, needs maintainer confirmation**). Decision 8 and the saga delegated actor namespace make that path unreachable for application principals; the package proves it.
13. **Recovery.** Each crash point is idempotent: after (a) the saga is unchanged apart from the request; after (b) a retried cancel or a resumed executor finds the void and performs (c); the void transaction is all-or-nothing in redb; restart creates no void and no commit. Backup and restore carry the record and the reader floor.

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
- A crash after the void and before the saga transition leaves the saga `BlockedAuthority` until cancel is retried or the saga is resumed; the worker does not discover it on its own.
- A legacy durable `Pending` row under the identity still blocks cancel with a retryable error.
- **Out of scope:** a public or operator void operation; voiding application-submitted keys; voiding compensating steps; cancel of `BlockedRetryable` or running sagas beyond today's rules; persisting request deadlines; `Pending`-to-void transitions; any change to saga row encoding, journal frames, or public Protobuf.
- **Open question 1:** `OUT-001` says an equal-input replay returns the originally persisted outcome. A void has none. Does the maintainer want a new `SPEC.md` requirement for the void replay rule before acceptance, and is `IDEMPOTENCY_KEY_REUSE` with a distinct code acceptable, or should a new public error kind be added (wire and SDK change)?
- **Open question 2:** Is "owner principal or unscoped full-role orchestrator, without the step command's own capability" the intended rule, given the caller removes an effect the blocked authority could not perform anyway?
- **Open question 3:** May the first void raise the reader floor on a production store, or must activation be an explicit operator step?
- **Open question 4:** Should an orphaned legacy `Pending` row be voidable (exact `Pending`-to-void, mirroring the failure transition), or does no such row exist for saga steps on supported stores?
- **Open question 5:** Should the saga worker finish a `cancel_requested` saga whose identity is already voided without a second cancel call?
- **Verify before building:** that terminal idempotency records are never pruned while their saga row is live; that no principal can present a `saga:` actor id; that an Immediate transaction under Standard is ordered after every staged command group; and whether export's optional audit stream needs a redaction rule for the new audit row.

## Standing design tests

- **Interface safety:** no public surface can void an identity, name the identity to void, void a compensating step, or observe a void as success or as a replayed outcome.
- **Scale:** one void is one bounded point transaction with at most eight candidate reads and one audit row; at most one void exists per saga forward step, and the record is bounded by the existing 128 KiB envelope ceiling.

## Checks

- `tests/service/service_end_to_end.rs`: both race orders with explicit hooks at submission, group staging, and the void (no sleeps); authorization negatives; public-surface replay.
- `tests/storage_recovery/`: process-level crash at each point of decision 10; V3 receipt for tag 36; predecessor-reader refusal.
- Replication tests for follower apply, promotion, and mixed-version withholding.
- `crates/riffdb-proto/fixtures/` registry, readable registry, schema inventory, and wire vectors; golden envelope for the new record.
- A deterministic schedule test for `void_admission` against a concurrent commit group in `riffdb-commit`.
- `./scripts/check-version-topology`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`.
