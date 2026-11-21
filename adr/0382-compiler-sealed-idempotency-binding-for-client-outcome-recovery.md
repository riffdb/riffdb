---
adr: "0382"
title: Compiler Sealed Idempotency Binding For Client Outcome Recovery
status: proposed
tier: guarantee
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0198]
amends: []
supersedes: []
requirements: [DRV-001, DRV-003, DRV-012, PYD-002, PYD-012]
packages: [WP-957]
obligations:
  - id: catalog-declares-idempotency-input
    description: Generated operations catalog V7 states every command entry's compiler-declared idempotency input, null when the command stores no outcome, and the driver host refuses an unstated or foreign binding.
    package: WP-957
    proof: every_command_states_its_compiler_declared_idempotency_input
  - id: v6-catalog-refused-with-regeneration
    description: A V6 catalog is refused with a typed error that names the regeneration command; no predecessor reader exists.
    package: WP-957
    proof: a_catalog_without_declared_idempotency_inputs_requires_regeneration
  - id: symbolic-recovery-returns-stored-outcome
    description: The symbolic Rust API returns the stored outcome after an uncertain submission, with one exact lookup and no resubmission.
    package: WP-957
    proof: symbolic_command_returns_the_stored_outcome_after_an_uncertain_submission
  - id: generated-recovery-returns-stored-outcome
    description: The generated Rust API returns the stored outcome through the same routine.
    package: WP-957
    proof: generated_command_returns_the_stored_outcome_after_an_uncertain_submission
  - id: unresolved-lookup-stays-unknown
    description: A lookup that finds nothing leaves OutcomeUnknown on both Rust surfaces.
    package: WP-957
    proof: symbolic_command_reports_outcome_unknown_when_no_outcome_is_stored
  - id: in-process-binding-recovers
    description: The in-process request the Python binding sends recovers by the idempotency input its generated module states, and a request that does not state it is refused.
    package: WP-957
    proof: an_uncertain_in_process_command_returns_its_stored_outcome
  - id: undispatched-lookup-is-typed
    description: Only a lookup the transport's typed error marks as never dispatched is issued again.
    package: WP-957
    proof: a_request_offered_to_a_closed_connection_failed_before_dispatch
    boundary_exempt_reason: The classification reads a transport error type that arises only from a connection-teardown race no public-boundary test can force.
  - id: language-runners-recover-equally
    description: The Go, TypeScript, and Python conformance runners observe the stored outcome after an injected uncertain submission and OutcomeUnknown when nothing is stored.
    package: WP-957
    proof: uncertain_command_recovery_is_equal_across_language_runners
review_triggers:
  - A command entry omits its idempotency input, or a reader infers it from anything but the catalog or the generated binding.
  - The driver host accepts an idempotency input named by its local caller.
  - Recovery resubmits a command, repeats a lookup that was sent, or exceeds three dispatches.
  - A V6 catalog is read, or a predecessor reader is added.
  - A public command constructor makes the recovery binding optional or defaulted.
  - An acceptance stamp is written by anyone other than the maintainer.
---
# ADR-0382: Compiler Sealed Idempotency Binding For Client Outcome Recovery

## Context

After an uncertain command submission the generated Rust binding looked the
outcome up once by the same idempotency key, while the symbolic Rust API, and
through it the driver host and the Go, TypeScript, and Python bindings,
reported `OutcomeUnknown` without asking. The same failure therefore returned
a stored outcome on one surface and an error on four. `DRV-012` and `PYD-012`
require equal recovery across languages, and the maintainer decided on
2026-11-21 that the lookup belongs in the shared path.

The lookup needs the command's contract lineage, name, and idempotency key.
The key is whichever input the contract names in its `idempotency_key` clause.
Only the compiled plan and generated per-command code knew that name. The
symbolic command, the generated operations catalog (V6), and the local driver
protocol did not carry it, so the shared path could not form the lookup.

## Decision

1. The generated operations catalog advances to
   `riffdb-generated-application-operations/v7`. V7 is V6 plus one field on
   every command entry, `idempotency_input`: the name of the input the plan
   declares, or `null` for a command that stores no outcome (a command with no
   idempotency clause, or a saga control operation). The key is always present.
2. V7 is the only command-bearing identity written or read. A V6 catalog is
   refused with `CatalogError::RegenerationRequired`, whose message names
   `riffdb application lock --write`. There is no V6 reader and no dual-read path.
   V2 through V5, which carry no commands, are unchanged.
3. The driver host takes the binding from the catalog and the lineage from the
   exact lock. It never accepts an idempotency input from its local caller.
   The Go and TypeScript socket protocol is unchanged.
4. The in-process request of the Python binding gains a required
   `idempotency_input` (a name or `null`). The generated Python module emits
   it from the compiled plan, as it already emits the plan hash. A request
   that omits the key, or names an input the command does not carry, is
   refused before anything is sent. That path has no catalog to read, so the
   compiler-generated module is its sealed source.
5. `ApplicationCommand::new` takes a required `CommandOutcomeRecovery`:
   `IdempotencyInput { contract_lineage, input }` or `NoStoredOutcome`. The
   named input must be present as a nonempty string or a UUID. There is no
   default and no optional form.
6. One routine in the Rust client performs recovery for every surface: submit
   within the attempt budget; if that ends in `OutcomeUnknown`, issue the
   exact same-key lookup once; return a found outcome as the command's
   response; otherwise report `OutcomeUnknown`. The symbolic and generated
   command forms are its only two lookup sources.
7. A lookup the transport's typed error marks as never dispatched is issued
   again on a fresh connection, at most three dispatches in all. A lookup
   that was sent is never repeated, whatever its result. Recovery never
   resubmits the command, and each dispatched lookup keeps the channel's own
   request deadline.
8. A UUID idempotency input is looked up under its canonical text, which is
   the text the server stores the outcome under.

## Options considered

1. **Catalog declares the binding (chosen):** the compiler states it once and
   the host reads it. The socket protocol and the Go and TypeScript generators
   do not change.
2. **Each binding sends the input name with every invocation:** rejected. The
   host would trust a name supplied by its local caller, and the protocol and
   three generators would change.
3. **The server resolves the key from a resubmitted input:** rejected. It adds
   a wire message and moves client recovery into the authoritative path.
4. **Keep V6 readable beside V7:** rejected. Catalogs are generated artifacts;
   regenerating is the upgrade, and a second reader would leave a path with no
   recovery.

## Consequences

- Breaking: every application and adapter with commands must be regenerated
  with the new CLI. Regeneration rewrites `generated/mcp/tools.json`, the
  generated Python module, and the two matching hashes in the application
  lock. Contract bundles, plan hashes, and stored database bytes do not
  change, so no data conversion exists or is needed.
- Breaking: every Rust caller of `ApplicationCommand::new` states the
  recovery binding.
- Breaking: a Python runtime and a generated Python module from different
  releases refuse each other's command requests.
- A stored outcome is now returned where four surfaces reported
  `OutcomeUnknown`. Callers that resolved those themselves keep working.
- Not covered: items of a symbolic command batch that end in uncertainty
  still re-enter by resubmission under the same key and report
  `OutcomeUnknown` without a lookup. Contextual reactions resolve by their
  event delivery identity and declare `NoStoredOutcome`.

## Standing design tests

- **Interface safety:** a public caller cannot build a command without
  stating how its uncertainty resolves, cannot make the host use a binding the
  compiler did not emit, and cannot cause a resubmission through recovery.
- **Scale:** recovery adds at most one served lookup and three dispatches per
  uncertain command, independent of data size and concurrency.

## Checks

- `crates/riffdb-driver-host/tests/application_boundary.rs` freezes the V7
  field, its refusals, and the V6 refusal.
- `tests/grpc/standby_failover_uncertainty.rs` proves both Rust surfaces
  against a peer that loses the connection and then answers the lookup.
- `crates/riffdb-driver-host/tests/in_process_recovery.rs` proves the Python
  in-process path; the driver host's own tests prove the locally invoked path.
- `./scripts/check-version-topology` holds V6 retired and V7 current;
  `./scripts/check-generated` holds every regenerated catalog and lock.
- Open under WP-957: the per-language conformance runners do not yet inject
  an uncertain submission.
