---
adr: "0382"
title: Input Bound Outcome Recovery For Uncertain Commands
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0179, ADR-0198]
amends: []
supersedes: []
requirements: [DRV-001, DRV-003, DRV-012, PYD-002, PYD-012, CTX-004, CTX-007]
packages: [WP-957]
obligations:
  - id: server-answers-only-for-the-request
    description: RecoverOutcome returns a stored outcome only when its canonical input hash equals the submitted request's, reports idempotency-key reuse for a key that holds different input, and never admits or executes.
    package: WP-957
    proof: uncertain_command_recovery_is_equal_across_language_runners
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
  - id: host-accepts-no-caller-binding
    description: The driver host and the Python in-process path accept no idempotency binding from their local caller.
    package: WP-957
    proof: a_request_that_names_its_own_idempotency_binding_is_refused
  - id: undispatched-call-is-typed
    description: Only a recovery call the transport's typed error marks as never dispatched is issued again.
    package: WP-957
    proof: a_request_offered_to_a_closed_connection_failed_before_dispatch
    boundary_exempt_reason: The classification reads a transport error type that arises only from a connection-teardown race no public-boundary test can force.
  - id: catalog-declares-idempotency-input
    description: Generated operations catalog V7 states every command entry's compiler-declared idempotency input, and the driver host refuses an unstated or foreign binding.
    package: WP-957
    proof: every_command_states_its_compiler_declared_idempotency_input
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
  - RecoverCommandOutcome changes tag, shares another operation's registry declaration, or is exposed on MCP or REST.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0382: Input Bound Outcome Recovery For Uncertain Commands

## Context

After an uncertain command submission only the generated Rust binding looked
the outcome up, by the key-only `GetOutcome` call. The symbolic Rust API, and
through it the driver host and the Go, TypeScript, and Python bindings,
reported `OutcomeUnknown`. `DRV-012` and `PYD-012` require equal recovery
across languages, and the maintainer decided on 2026-11-21 that recovery
belongs in the shared path.

A key-only lookup cannot be safe there. It needs the name of the idempotency
input, which only the compiled plan knew, and it returns whatever outcome the
key holds, including the outcome of a different request that reused the key.
The first revision of this record sealed the input name into the catalog and
the Python module. Review found that the stored-outcome mode could then
return another request's outcome, so the key and the comparison moved to the
server.

## Decision

1. `CommandService.RecoverOutcome(ExecuteCommandRequest) returns
   (GetOutcomeResponse)` is added. The request is the exact submitted
   command request.
2. The server prepares the active command as execution does, extracts the key
   from the request, and authorizes before any key probe, exactly as
   executing the command would be authorized. It selects the stored plan as
   execution does, normalizes the input, and derives the canonical input hash
   with the same function execution uses. A stored outcome with an equal
   hash is returned; a record the key holds for a different hash is reported
   as `IdempotencyKeyReuse`; an absent record is `NotFound`; a pending one is
   `OutcomeUnknown`. Recovery never admits, reserves, or executes. On a
   replicated primary a found outcome waits for commit quorum and requires a
   valid primary lease.
3. RecoverOutcome is its own durable service operation,
   `ServiceOperationV1::RecoverCommandOutcome` (tag 63), with its own
   registry declaration (`ExecuteCommandRequest` to `GetOutcomeResponse`,
   command exchange bounds, `InvokeCommand`, read-only, gRPC and in-process
   ingress only). It is not exposed on MCP or REST. It is authorized with the
   same permission and stored-fact checks as an outcome lookup and audited
   under its own tag; a succeeded record links the stored command. ADR-0179
   is unchanged. The new tag is written into service-audit record V2.
4. One routine in the Rust client recovers for every surface: symbolic and
   generated commands, batch items that re-enter individually after an
   uncertain batch, the generated CLI (`command run`), and the driver host for
   Go, TypeScript, and Python. After an uncertain submission it offers the
   exact request once to RecoverOutcome and returns a found outcome as the
   command's response; otherwise it reports `OutcomeUnknown`.
5. A contextual reaction is not recovered by RecoverOutcome (maintainer
   decision, option A). The server replaces a reaction command's idempotency
   value with one derived from the causation token (`CTX-004`), so the
   submitted request derives a different key. An uncertain reaction is
   re-executed instead: the symbolic and generated Rust reaction paths, and
   through them the driver host for Go, TypeScript, and Python and the Python
   in-process path, send the same reaction, selection, causation token, and
   command again under a fresh request ID. The server derives the same key
   and replays the stored outcome (`CTX-007`); a reaction never admitted is
   executed once. Only an uncertain result is re-executed, at most three
   dispatches in all, and the re-executions are bounded by one request
   deadline; a reaction still uncertain reports `OutcomeUnknown`. No other
   SDK has its own reaction path.
6. The whole recovery is bounded by one request deadline. A call the
   transport's typed error marks as never dispatched is issued again on a
   fresh connection, at most three dispatches. A call that was sent is never
   repeated, and recovery never resubmits the command.
7. A server that answers `Unimplemented` is reported as
   `ProtocolFailureKind::OutcomeRecoveryUnsupported` (driver code
   `RDB-DRIVER-0102`, Python `OutcomeRecoveryUnsupported`), which names the
   server upgrade.
8. Kernel saga operations store no command outcome and are never offered to
   recovery. Loss of the local driver socket after the host accepted an
   invocation is reported as `OutcomeUnknown` with
   `resolve_with_same_idempotency_key`.
9. The driver host and the Python in-process path accept no idempotency
   binding from their local caller. The in-process request field
   `idempotency_input` and its `RegenerationRequired` refusal are retired; a
   request that names a binding is invalid input.
10. Generated operations catalog V7 and its `idempotency_input` are retained
    (maintainer decision). Recovery does not read the field. It is the
    catalog's statement of each command's compiler-declared idempotency
    input: the driver host checks it against the command's input schema when
    it loads a catalog, so a catalog whose binding is unstated, absent from
    the input, or of an unsupported type is refused before any invocation,
    and a V6 catalog is refused with `CatalogError::RegenerationRequired`.
    Generated bindings and tools read the binding from one sealed place
    rather than re-deriving it. The Python in-process request field of the
    same name is retired (point 9); the catalog field is not.
11. `DRV-001` as amended by this record reads, for reactions: "A contextual
    reaction's idempotency value is bound by the server from its causation
    token, so an uncertain reaction MUST NOT be offered to `RecoverOutcome`:
    the client MUST re-execute the same reaction with the same causation
    token, selection, and command, at most three dispatches within one
    request deadline, and the server MUST replay the outcome stored under the
    token-bound key without a second commit; a reaction still uncertain after
    that reports `OutcomeUnknown`." "Contextual reactions" is removed from
    its list of surfaces offered to `RecoverOutcome`. The front matter's
    `amends` lists records, not requirements, so it stays empty; the text is
    in `SPEC.md`.

## Options considered

1. **Server-derived key and comparison (chosen):** the server already owns
   the key, the plan, and the hash, so no client can name a wrong input or
   receive another request's outcome.
2. **Catalog-sealed input name with a client lookup (first revision):**
   rejected. A key-only lookup returns another request's outcome under a
   reused key, and the binding must be carried by every surface.
3. **Reuse `ResolveCommandOutcome` as the operation (ADR-0179):** rejected.
   Recovery takes a different request and authorization path, so it gets its
   own declaration and tag.

## Consequences

- Breaking: a server without RecoverOutcome refuses recovery by naming the
  upgrade; an old server still serves the command itself.
- A new durable audit operation tag with no new audit record version. A
  binary built before tag 63 that reads such a record refuses it with
  `DurableCodecErrorKind::CorruptData`, exactly as it refuses tags
  `0x28`–`0x39` written by later binaries. Before 1.0 an older binary is not
  supported on a newer store; the store's format markers refuse it first.
- An uncertain reaction costs at most two more reaction dispatches within one
  deadline. A re-execution after the lease or token has expired can still
  resolve the exact prior outcome (`CTX-005`) but admits no new command.
- Catalog V7 stays the command-bearing catalog identity; nothing is
  regenerated by this record beyond the retired Python request field.

## Standing design tests

- **Interface safety:** a caller cannot name the key recovery uses, cannot
  receive an outcome stored for a different request, and cannot cause a
  resubmission or an execution through recovery.
- **Scale:** recovery adds at most one served call and three dispatches per
  uncertain command within one deadline, independent of data size.

## Checks

- `tests/grpc/standby_failover_uncertainty.rs` proves both Rust surfaces,
  batch re-entry, key reuse, pending outcomes, failover, and the upgrade
  refusal against a peer that loses the connection.
- `tests/drivers/recovery_parity.py` runs every language runner and the CLI
  against a real server behind a severing proxy, stored and unknown.
- `tests/public_guarantees/uncertainty_and_restart_recovery.rs` proves the
  real server refuses a different request under a used key.
- `tests/public_guarantees/reaction_uncertainty_reexecution.rs` severs a
  reaction's reply from a real `riffdbd` after commit and proves the
  re-executed reaction replays the stored outcome, a further re-execution
  under another caller value replays it again, one commit exists, and its
  provenance names the reaction's command, request, plan, and agent.
- `crates/riffdb-proto/tests/generated_operation_validation.rs` holds the
  registry declaration; the storage-API codec tests hold tag 63.
