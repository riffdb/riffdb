---
adr: "0409"
title: Generated Saga Facades Match the Saga Client Runtime
status: accepted
tier: surface
date: 2026-11-29
accepted: 2026-11-29
acceptance: 'maintainer, in session, 2026-11-29: exact text accepted as it stands at 57fb80aed'
requires: [ADR-0334, ADR-0106, ADR-0148, ADR-0399]
amends: []
supersedes: []
requirements: [DRV-001, GEN-004, GEN-005]
packages: [WP-1002]
# No deferred obligation: no proof exists before building. Each planned proof
# named under Checks is tagged with the requirement it proves when WP-1002
# lands.
obligations: []
review_triggers:
  - A generated saga facade in any language sends an idempotency key, a hint spelling or an operation shape the Rust saga client does not send.
  - A saga status, disposition or outcome name outside ADR-0334's sets reaches a generated type, or an unknown one is passed through as a string.
  - The conformance application stops declaring a saga, or check-sdk-runtimes stops compiling or type-checking a generated saga facade.
---
# ADR-0409: Generated Saga Facades Match the Saga Client Runtime

## Context

WP-897 (26e1486a7) generated saga facades in four languages from
`template_generation.rs`, but no compiled fixture declares a saga, so none was
ever built. The Rust template (`RUST_SAGAS`) calls the
`StableApplicationClient` saga methods with signatures they do not have and
fails with 28 errors. The other three disagree with the Rust runtime and with
each other. TypeScript, Go and Python cancel send an `idempotency_key` the
service ignores: SPEC DRV-001 keys kernel saga operations by their saga
identity, never by a command idempotency key. TypeScript `get` sends the
unnamed `__saga_get__` command with no saga name. The wait is spelled
`await_millis` in TypeScript and Go and `__await_millis` in Rust and Python,
and the service accepts both, although `await_millis` is a legal saga input
name. The TypeScript view declares an `outcome` union with
`FailedAndCompensated` and `CompensationEscalated`, which the service never
emits, and leaves `status` an untyped string. A generated surface that does
not compile, or types values the server cannot send, is not a safe public
surface. ADR-0399 lets these signatures break before 1.0.

## Decision

1. **One shape.** Each generated saga exposes `start`, `get`, `await`,
   `cancel` and `resume` in Rust, Go, TypeScript and Python. Each sends the
   request the Rust `StableApplicationClient` saga method sends, and the
   generated Rust facade calls that method directly. Retry, replay and
   uncertainty stay in the Rust client (DRV-001, ADR-0106, ADR-0148).
2. **Wire spelling.** Each hint has exactly one spelling. The command name is
   the compiled saga name. The operation goes in `__saga_op`, the identity in
   `saga_id` and the wait in `__await_millis`. The service stops reading
   `await_millis` and `__saga_id` as hints, so `await_millis` is ordinary
   saga input. It accepts the `__saga_<op>__` command form only with an empty
   suffix, for the operator CLI's by-identity path, and refuses a named
   suffix as invalid input.
3. **Cancel.** `cancel` takes only the saga identity: no idempotency-key
   parameter, no generated key and no `idempotency_key` field. Repeating it
   under the same identity is the recovery DRV-001 defines.
4. **Results.** `start` returns the disposition and instance view. `get`,
   `await`, `cancel` and `resume` return an optional instance view: Rust
   `Option`, Go a nil pointer, TypeScript `null` and Python `None`. The
   absent value means the `not_found` disposition and nothing else; every
   other failure is the binding's typed error.
5. **View.** The generated view has the fields of `ClientSagaInstanceView`
   and `ClientCommittedSagaStep`, in each language's idiom. `status` is a
   closed union of exactly ADR-0334's nine `SagaLifecycleStatusV1` values,
   and `disposition` is one of `admitted`, `replayed` and `observed`. The
   TypeScript `outcome` union is removed, with its `Started`, `InProgress`,
   `FailedAndCompensated`, `CompensationEscalated` and `NotFound` members.
   An unknown status or disposition is an invalid response, never a
   passthrough string.
6. **Wait.** `start` takes an optional wait and `await` a required one, as
   Rust `Duration`, Go `time.Duration`, Python `datetime.timedelta` and
   TypeScript `bigint` milliseconds. Each binding refuses a wait above
   ADR-0334's 30 s before sending.
7. **Conformance.** The conformance application
   (`fixtures/driver/conformance-app`) declares one saga with a compensated
   step. Its generated Rust, Go, TypeScript and Python bindings are checked
   in, and `scripts/check-sdk-runtimes` compiles and type-checks all four, so
   a template that drifts from its runtime fails CI.
8. **Compatibility.** Generated saga signatures and the TypeScript view
   change, and the two service aliases are removed. Per ADR-0399 this
   needs no migration path. No durable format, Protobuf field or MCP tool
   changes.

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):** this narrows the surface. A
  caller can no longer give cancel a key that looks like it controls
  idempotency but does not. It can no longer pass `await_millis` as saga
  input and have it read as a wait, or receive a status or outcome name that
  ADR-0334 does not define. An unbounded wait is refused before it is sent.
  Every operation still runs through the one application service, its
  authorization and the saga runtime. Nothing becomes an opt-out.
- **Scale:** each operation is one bounded request for one saga identity.
  The view is bounded by ADR-0334's step count and ledger caps. No scan, list
  or fan-out is added.

## Checks

- A public-boundary Rust test, in `tests/driver_conformance_remote_client.rs`,
  drives the conformance saga through the generated Rust facade against a
  real daemon. It starts the saga, then gets it, awaits it to completion,
  starts a second instance and cancels it to `compensated`, and resumes a
  `blocked_authority` instance. It asserts an absent view for an unknown
  identity, and that cancel repeated under the same identity returns the same
  terminal view with no second compensation.
- `scripts/check-sdk-runtimes` builds and type-checks the generated Go,
  TypeScript and Python saga facades. The shared drift corpus gains the saga
  operations, with identical closed error classes in every binding (GEN-005).
- Service tests: `await_millis` is saga input and not a wait, and a named
  `__saga_<op>__<Name>` command is refused.
- `./scripts/check-generated`, with the generation-model and generated-client
  fixture diffs given human review.
