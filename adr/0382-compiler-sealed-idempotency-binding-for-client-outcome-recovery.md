---
adr: "0382"
title: Input Bound Outcome Recovery For Uncertain Commands
status: accepted
tier: guarantee
date: 2026-11-21
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: accepted the exact text at the tip of builder-e-recover-outcome (490bd4c75), titled Input Bound Outcome Recovery For Uncertain Commands'
requires: [ADR-0179, ADR-0198]
amends: []
supersedes: []
requirements: [DRV-001, DRV-003, DRV-012, PYD-002, PYD-012, CTX-004, CTX-005, CTX-007]
packages: [WP-957]
obligations:
  - id: server-answers-only-for-the-request
    description: RecoverOutcome returns a stored outcome only when its canonical input hash equals the submitted request's, reports idempotency-key reuse for a key that holds different input, and never admits or executes.
    package: WP-957
    proof: uncertain_command_recovery_is_equal_across_language_runners
    boundary_proof: recovery_of_a_different_request_under_a_used_key_reports_key_reuse_and_discloses_nothing
  - id: recovery-admits-nothing
    description: RecoverOutcome of a request with no stored record answers NotFound and reserves or admits nothing, so the same request then commits as a first commit.
    package: WP-957
    proof: recovery_of_an_unstored_request_is_not_found_and_admits_nothing
  - id: recovery-answers-pending-by-input
    description: A pending admission of the same request is OutcomeUnknown and a pending admission of a different request under the key is IdempotencyKeyReuse, on the real service code.
    package: WP-957
    proof: recovery_of_a_pending_admission_is_unknown_for_its_request_and_key_reuse_for_another
  - id: recovery-is-owner-scoped
    description: A stored record that names another principal or tenant is never released by RecoverOutcome, and a caller without the command permission is denied before any key probe.
    package: WP-957
    proof: recovery_never_releases_an_outcome_owned_by_another_principal_or_tenant
  - id: symbolic-recovery-returns-stored-outcome
    description: The symbolic Rust API returns the stored outcome after an uncertain submission through one RecoverOutcome call, without resubmitting.
    package: WP-957
    proof: symbolic_command_returns_the_stored_outcome_after_an_uncertain_submission
  - id: generated-recovery-returns-stored-outcome
    description: The generated Rust API returns the stored outcome through the same routine.
    package: WP-957
    proof: generated_command_returns_the_stored_outcome_after_an_uncertain_submission
  - id: another-inputs-outcome-is-never-returned
    description: A key that holds a different request's outcome is reported as idempotency-key reuse on both Rust surfaces.
    package: WP-957
    proof: symbolic_command_never_receives_another_inputs_outcome_under_the_same_key
  - id: unresolved-recovery-stays-unknown
    description: An absent or pending outcome leaves OutcomeUnknown.
    package: WP-957
    proof: symbolic_command_reports_outcome_unknown_when_no_outcome_is_stored
  - id: batch-item-recovers
    description: A batch item that re-enters individually after an uncertain batch returns its stored outcome.
    package: WP-957
    proof: a_batch_item_returns_the_stored_outcome_after_an_uncertain_batch
  - id: old-server-refused-by-naming-upgrade
    description: A server without RecoverOutcome is reported as a typed refusal that names the server upgrade.
    package: WP-957
    proof: a_server_without_the_recovery_call_is_refused_by_naming_the_upgrade
  - id: recovery-has-its-own-operation
    description: RecoverOutcome is the durable service operation RecoverCommandOutcome (tag 63) with exactly one registry declaration, bounded as command execution is.
    package: WP-957
    proof: every_public_operation_has_exactly_one_registry_declaration
  - id: recovery-audit-is-tag-63
    description: A succeeded RecoverCommandOutcome audit record carries the stored command's link and persists tag 63; a reader that does not know a persisted operation tag refuses the record with a typed codec error.
    package: WP-957
    proof: recover_command_outcome_audit_is_tag_63_and_unknown_tags_are_refused
    boundary_exempt_reason: The tag and its refusal are a durable codec invariant of the storage API; the public boundary cannot write an arbitrary operation tag.
  - id: uncertain-reaction-is-reexecuted
    description: A contextual reaction whose reply is lost after commit is re-executed with the same causation token, never offered to RecoverOutcome; a real daemon replays the stored outcome with no second commit, and the commit carries the reaction's provenance.
    package: WP-957
    proof: a_lost_reaction_reply_is_reexecuted_and_replays_its_stored_outcome
  - id: stale-lease-reaction-replays-first
    description: A reaction that committed, lost its reply, and whose lease was redelivered before re-execution returns its stored outcome replayed rather than authorization_denied; another principal presenting the token receives no outcome.
    package: WP-957
    proof: a_reaction_whose_lease_moved_on_after_a_lost_reply_replays_its_stored_outcome
  - id: replay-only-never-resumes-pending
    description: Coordinator admission of a reaction whose lease is not live never resumes a durable pending admission (OutcomeUnknown, nothing written) and admits nothing for a vacant key; the same pending admission under a live lease resumes once.
    package: WP-957
    proof: replay_only_admission_never_resumes_a_pending_admission_or_admits_a_vacant_one
    boundary_proof: a_stale_reaction_token_never_resumes_a_stored_pending_admission_and_a_live_redelivery_completes_it_once
  - id: resumed-pending-fuses-its-start
    description: A stored pending admission resumed by a later request whose Started record was never written commits Started and the terminal record in one transaction, so a real daemon completes it once and keeps serving; the resuming request's audit is exactly one Started then one Succeeded record linked to the commit, and the commit's provenance names the seeded admission, command, plan, and actor.
    package: WP-957
    proof: a_stale_reaction_token_never_resumes_a_stored_pending_admission_and_a_live_redelivery_completes_it_once
  - id: resumed-pending-failure-fuses-its-start
    description: A resumed pending admission whose re-execution fails deterministically is terminalized once as CommandExecutionFailed with its Started record in the same transaction, audited as exactly one Started then one Failed record; the failure replays, writes no application commit, outcome, or provenance, and the daemon keeps serving.
    package: WP-957
    proof: a_resumed_pending_admission_whose_reexecution_fails_records_one_execution_failure
  - id: resumed-pending-evaluates-on-the-writer-private-frontier
    description: A pending admission resumed behind a commit the writer has not yet published is evaluated on the writer-private frontier and admitted by the same-transaction candidate recheck, committing exactly once with one Started and one linked Succeeded audit record and provenance naming the seeded admission.
    package: WP-957
    proof: a_resumed_pending_admission_behind_an_unpublished_commit_completes_once
  - id: reaction-reexecution-answer-is-definite-or-unknown
    description: A reaction committed on a node that lost the reply is the replayed outcome or OutcomeUnknown after re-execution, never the re-execution's FollowerMode or AuthorizationDenied refusal.
    package: WP-957
    proof: a_reaction_failed_over_after_commit_with_a_lost_reply_is_replayed_or_unknown_never_refused
  - id: saga-dispatch-names-are-refused
    description: The compiler refuses a command sharing a saga's name, a command named with the `__saga_` prefix, and a `__saga_op` input, with source-span snapshots.
    package: WP-957
    proof: a_command_sharing_a_saga_name_is_refused
    boundary_proof: a_reserved_saga_dispatch_name_is_refused_as_an_input_or_command_name
  - id: in-process-saga-not-recovered
    description: An uncertain saga operation from the Python in-process path reports OutcomeUnknown and is never offered to RecoverOutcome.
    package: WP-957
    proof: an_uncertain_in_process_saga_operation_is_never_offered_to_recovery
  - id: host-accepts-no-caller-binding
    description: The driver host and the Python in-process path accept no idempotency binding from their local caller.
    package: WP-957
    proof: a_request_that_names_its_own_idempotency_binding_is_refused
  - id: undispatched-call-is-typed
    description: Only a recovery call the transport's typed error marks as never dispatched is issued again.
    package: WP-957
    proof: a_request_offered_to_a_closed_connection_failed_before_dispatch
    boundary_exempt_reason: Internal-type invariant. The classification is a pure function of the transport's typed error (hyper's canceled kind, never message text), and the test constructs that type directly; the connection-teardown race that yields it in production cannot be forced at a public boundary.
  - id: catalog-declares-idempotency-input
    description: Generated operations catalog V7 states every command entry's compiler-declared idempotency input, and the driver host refuses an unstated or foreign binding.
    package: WP-957
    proof: every_command_states_its_compiler_declared_idempotency_input
  - id: catalog-binding-is-string-or-uuid
    description: The driver host refuses a catalog whose stated binding's input schema is not a JSON string (a direct string or UUID).
    package: WP-957
    proof: a_binding_whose_input_is_not_a_string_or_uuid_is_refused
  - id: v6-catalog-refused-with-regeneration
    description: A V6 catalog is refused with a typed error that names the regeneration command.
    package: WP-957
    proof: a_catalog_without_declared_idempotency_inputs_requires_regeneration
review_triggers:
  - SDK recovery uses the key-only GetOutcome lookup, or RecoverOutcome answers for anything but the exact submitted request.
  - RecoverOutcome admits, reserves, or executes, or is authorized more weakly than executing the command.
  - Recovery resubmits a command, repeats a call that was sent, exceeds three dispatches, or outlives one request deadline.
  - The driver host accepts an idempotency binding from its local caller.
  - An uncertain contextual reaction is offered to RecoverOutcome, re-executed under a different causation token, or re-executed beyond three dispatches or one request deadline.
  - A contextual reaction whose lease is not live admits or resumes a command, or a stored reaction outcome is released without the token's principal and the stored owner, tenant, and partition checks.
  - The client returns a reaction re-execution's answer as itself when it is not a replayed outcome, CommandExecutionFailed, or IdempotencyKeyReuse.
  - A contract command can share a saga's name, carry the `__saga_` name prefix, or declare a `__saga_op` input.
  - A saga operation on any binding is offered to RecoverOutcome.
  - The coordinator builds a terminal-only command audit transition, or a command's Started record becomes durable before its terminal transaction.
  - Evaluation-frontier eligibility changes, or an attempt is evaluated on the writer-private or transaction-local path without the same-transaction candidate recheck, or with read or conflict validation that differs from a fresh terminal attempt's on that frontier.
  - RecoverCommandOutcome changes tag, shares another operation's registry declaration, or is exposed on MCP or REST.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0382: Input Bound Outcome Recovery For Uncertain Commands

## Context

After an uncertain submission only the generated Rust binding looked the
outcome up (key-only `GetOutcome`); every other surface reported
`OutcomeUnknown`. `DRV-012` and `PYD-012` require equal recovery across
languages, in the shared path (maintainer decision, 2026-11-21). A key-only
lookup returns whatever the key holds, even another request's outcome.

## Decision

1. `CommandService.RecoverOutcome(ExecuteCommandRequest) returns
   (GetOutcomeResponse)` takes the exact submitted command request.
2. The server prepares the active command as execution does and extracts the
   key from the request. Before any key probe it requires `InvokeCommand`;
   after it, it answers only when the stored owner, tenant, and partition
   match the caller, so a caller who could not execute the command learns
   nothing. It derives the canonical input hash from the stored plan and
   normalized input with admission's function. Its answers, compared before
   the record's state is read: an equal hash with a stored outcome is
   `Found`; an equal hash with a stored deterministic failure is
   `CommandExecutionFailed`; a different hash is `IdempotencyKeyReuse`,
   pending or terminal; an absent record is `NotFound`; an equal hash that is
   still pending is `OutcomeUnknown`. Recovery never admits, reserves, or
   executes. On a replicated primary a found outcome waits for commit quorum
   and requires a valid primary lease.
3. RecoverOutcome is its own durable service operation,
   `ServiceOperationV1::RecoverCommandOutcome` (tag 63, written into
   service-audit record V2), with its own registry declaration (command
   exchange bounds, `InvokeCommand`, read-only, gRPC and in-process ingress
   only), authorized as decision 2 states, never on MCP or REST. A succeeded
   audit record links the stored command. ADR-0179's key-only lookup stays
   the operator call, not recovery.
4. One routine in the Rust client recovers for every surface: symbolic and
   generated commands, batch items that re-enter individually after an
   uncertain batch, the generated CLI (`command run`), and the driver host for
   Go, TypeScript, and Python. After an uncertain submission it offers the
   exact request once to RecoverOutcome. A found outcome is the command's
   response; `IdempotencyKeyReuse`, `CommandExecutionFailed`, and the upgrade
   refusal of decision 7 are returned as themselves; every other answer,
   `NotFound` and `OutcomeUnknown` included, reports `OutcomeUnknown`.
5. A contextual reaction is not recovered by RecoverOutcome (maintainer
   decision, option A): its key is derived from the causation token
   (`CTX-004`), not the submitted request. The Rust reaction paths, used by
   the driver host and the Python in-process path, re-execute an uncertain
   reaction with the same reaction, selection, token, and command under a
   fresh request ID, at most three dispatches within one request deadline.
   A re-execution's answer is returned as itself only when it is definite
   about the first dispatch: a replayed outcome, `CommandExecutionFailed`, or
   `IdempotencyKeyReuse`. Every other answer or failure, `AuthorizationDenied`
   and `FollowerMode` included, reports `OutcomeUnknown`. No other SDK has its
   own reaction path.
6. The server replays first (maintainer decision). Only a live lease under an
   unexpired token admits or resumes a reaction command; any other lease
   state is admitted replay-only: a stored outcome under the token-bound key
   for the same principal and command is returned after the stored owner,
   tenant, and partition checks, a pending admission is never resumed and
   reports `OutcomeUnknown`, and no record is refused as unauthorized. The
   key is attempt-independent (`CTX-004`), so a live redelivery resumes a
   pending admission once; the token's claims bind database, incarnation,
   operation, consumer, principal, and capability revision (`CTX-005`,
   `CTX-007`).
7. Recovery is bounded by one request deadline. A call the transport's typed
   error marks as never dispatched is reissued on a fresh connection, at most
   three dispatches; a sent call is never repeated, nor the command
   resubmitted. `Unimplemented` is
   `ProtocolFailureKind::OutcomeRecoveryUnsupported` (`RDB-DRIVER-0102`,
   Python `OutcomeRecoveryUnsupported`), which names the server upgrade.
8. Kernel saga operations store no command outcome and are never offered to
   recovery on any binding: the client treats a submission naming a reserved
   `__saga_` operation or carrying `__saga_op` as one, as the server does.
   The compiler refuses, as `RDB-C002` with a saga-dispatch cause, a command
   sharing a saga's name, a command named with the `__saga_` prefix, and an
   input named `__saga_op`. A lost local driver socket after acceptance is
   `OutcomeUnknown` with `resolve_with_same_idempotency_key`.
9. A stored Pending (an earlier admission path's, or carried by ADR-0384's
   offline conversion) is resumed by a later request (maintainer decision).
   (a) Every command start is deferred, so no command reaches the
   coordinator with a durable `Started` record: its terminal audit
   transition, success or execution failure, fresh or resumed, writes
   `Started` and the terminal record in one transaction. The coordinator
   builds no terminal-only command transition.
   (b) A resumed Pending is evaluated on the frontier the writer selects,
   including the writer-private frontier behind an unpublished predecessor.
   It is admitted there only because the writer transaction's candidate
   recheck is authoritative and runs in the transaction that mutates: the
   stored Pending must still equal the attempt's, else an equal stored
   outcome or failure is replayed, else Integrity. Its conflict keys are
   acquired, and its reads taken through that transaction and validated
   against the unpublished predecessor, exactly as a fresh terminal
   attempt's; a deterministic fault there rolls back and re-drives it from
   the latest committed root, which the write transaction validates too.
10. The driver host and the Python in-process path accept no idempotency
    binding from their local caller; the in-process field `idempotency_input`
    and its `RegenerationRequired` refusal are retired (invalid input now).
11. Catalog V7 and its `idempotency_input` are retained (maintainer
    decision); recovery does not read the field. Loading a catalog, the host
    requires every command entry to state it, as the declared input or
    `null`, and refuses a binding that is not one of the command's inputs or
    whose schema is not a JSON string (a direct string or UUID). V6 is
    refused with `CatalogError::RegenerationRequired`. `null` is accepted, as
    the catalog cannot tell a read-only command or saga from a mutating one.
12. Requirement text. The acceptance commit replaces `DRV-001` and `DRV-003`
    as they stand on main (the first revision's wording) and `CTX-005` with
    the text below, verbatim. `amends` lists records, so it stays empty.

> - `DRV-001`: The first-party Rust application client MUST remain the sole owner
>   of remote endpoint/TLS trust, connection pooling, credential/database
>   handshake, public-status validation, retry, replay, uncertainty recovery,
>   cancellation, read-after-commit, and reactive cursor resumption.
>   After an uncertain contract command submission the Rust client MUST offer
>   the exact submitted request once to the server's input-bound
>   `RecoverOutcome` call before reporting `OutcomeUnknown`, for every calling
>   surface: symbolic and generated commands, command batch items that re-enter
>   individually, the generated CLI, and driver-hosted Go, TypeScript, and
>   Python. SDK recovery MUST NOT use the key-only `GetOutcome` lookup. The
>   server MUST answer only for that request: a stored outcome whose canonical
>   input hash equals the request's MUST be returned as the command result, a
>   stored deterministic failure of that request MUST be returned as
>   `CommandExecutionFailed`, a record the same key holds for different input
>   MUST be reported as idempotency-key reuse, a pending record of that request,
>   or an absent record, MUST leave the outcome unknown, and recovery MUST NOT admit, reserve, or
>   execute. `RecoverOutcome` MUST require the permission to invoke the
>   command, MUST release an answer only when the stored owner, tenant, and
>   partition match the caller, and MUST reveal nothing to a caller who could
>   not execute the command. A recovery call that provably never left the
>   process MAY be issued again on a fresh connection, at most three
>   dispatches; a call that was sent MUST NOT be repeated, recovery MUST NOT
>   resubmit the command, and the whole recovery MUST be bounded by one
>   request deadline. A server without the call MUST be reported as a typed
>   refusal that names the server upgrade. Kernel saga operations store no
>   command outcome and are keyed by their saga identity, so an uncertain saga
>   operation MUST NOT be offered to `RecoverOutcome` on any binding; it
>   reports `OutcomeUnknown` and is resolved by reading or repeating it under
>   that identity. A contextual reaction's idempotency value is bound by the
>   server from its causation token, so an uncertain reaction MUST NOT be
>   offered to `RecoverOutcome`: the client MUST re-execute the same reaction
>   with the same causation token, selection, and command, at most three
>   dispatches within one request deadline, and the server MUST replay the
>   outcome stored under the token-bound key without a second commit, also
>   after the reaction's lease expired or was redelivered (`CTX-005`); a
>   reaction still uncertain after that reports `OutcomeUnknown`. The loss of
>   a local driver socket after the host accepted an invocation is reported to
>   the binding as `OutcomeUnknown` with `resolve_with_same_idempotency_key`;
>   the binding's same-key resubmission is deduplicated by the server.
>   Same-key failover resubmission to a standby after recovery on the primary
>   reported `OutcomeUnknown` is the bounded attempt policy, not recovery, and
>   each peer runs the same input-bound recovery (ADR-0382).
> - `DRV-003`: The driver host MUST load one exact application lock, generated
>   operation catalog, database selector, and protected role credentials and
>   expose only named application operations present in that catalog.
>   The generated operation catalog MUST state every command entry's
>   idempotency input, as the input its contract names in the
>   `idempotency_key` clause or `null` for an entry without one. The driver
>   host MUST refuse a catalog that omits it, names an input the command does
>   not have, or names an input that is not a direct string or UUID, and MUST
>   refuse a V6 catalog with a typed error that names regeneration. The driver
>   host MUST NOT accept an idempotency binding from its local caller; outcome
>   recovery derives the key on the server from the submitted request
>   (ADR-0382).
>
> `CTX-005` Before a new reaction commit, the service MUST validate causation
> token, live lease, history incarnation, database, partition, principal, and
> target command. A reaction whose lease is no longer live, or whose token has
> expired, MUST run replay-only: the exact prior outcome stored under its
> token-bound key for the same principal and command MAY be returned, subject
> to the ordinary stored-fact checks, and a new command MUST NOT be admitted.

## Options considered

1. **Server-derived key and comparison (chosen).**
2. **Catalog-sealed input name with a client key lookup:** rejected; a
   key-only lookup returns another request's outcome.
3. **Reuse `ResolveCommandOutcome` (ADR-0179):** rejected; a different
   request and authorization path.
4. **Client-only mapping of a stale-lease refusal to `OutcomeUnknown`:**
   rejected; the caller never learns a committed reaction's outcome.

## Consequences

- Breaking: a server without RecoverOutcome refuses recovery by naming the
  upgrade; an old server still serves the command itself.
- A new durable audit operation tag with no new audit record version; a
  binary built before tag 63 refuses such a record with
  `DurableCodecErrorKind::CorruptData`, and the store's format markers refuse
  an older binary first.

## Standing design tests

- **Interface safety:** a caller cannot name the recovery key, receive an
  outcome stored for another request or principal, opt a command out of
  recovery, or cause an execution through recovery or a stale token.
- **Scale:** at most one served call and three dispatches per uncertain
  command within one deadline, independent of data size.

## Checks

The obligation proofs above; `tests/drivers/recovery_parity.py` runs every
language runner, `tests/public_guarantees/` a real `riffdbd`.
