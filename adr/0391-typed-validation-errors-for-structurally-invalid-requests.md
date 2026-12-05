---
adr: "0391"
title: Typed Validation Errors for Structurally Invalid Requests
status: accepted
tier: surface
date: 2026-11-22
accepted: 2026-11-22
acceptance: 'maintainer, in session, 2026-11-22: exact text accepted as it stands at fdc486840; Amendment 1 accepted in session, 2026-12-05, exact text as it stands at 0cc022288'
requires: [ADR-0006, ADR-0028]
amends: [ADR-0063]
supersedes: []
requirements: [API-001, SVE-001, SVE-002, SVE-003, SVE-004, SVE-005, SVE-006]
packages: [WP-990]
# No deferred obligation: no proof exists before building. Each planned proof
# is a pending requirement SVE-001..SVE-006 owned by WP-990, worded in
# docs/architecture/STRUCTURAL-VALIDATION-PENDING-REQUIREMENTS.md and added
# to SPEC.md, this record and the package by the acceptance commit.
obligations: []
review_triggers:
  - A structural rejection carries a field path, field number, length, count, offset, or any request byte.
  - A structural rejection is returned before authentication, database selection, or readiness admission, or changes their order.
  - Any riffdb.v1 server path returns a details-free status other than the accepted pre-authentication, cancellation, deadline, response-too-large, and emergency-internal cases.
  - An application RPC's InvalidRequest envelope changes.
---
# ADR-0391: Typed Validation Errors for Structurally Invalid Requests

## Context

SPEC says every API-neutral `PublicError` on gRPC carries checked `riffdb.v1.PublicError` bytes as `grpc-status-details-bin`. It also says the Rust client treats missing details as a closed protocol failure. Appendix C maps an input or schema error to "Validation error with bounded field diagnostics". Two `riffdb.v1` server paths break this. Both return a details-free `INVALID_ARGUMENT`:
- **The strict decoder.** `invalid_message_status` in `crates/riffdb-api-grpc/src/codec.rs` returns "invalid protobuf message" for any non-application RPC whose bytes fail `decode_public_message`.
- **Conversion to service DTOs.** `invalid_request()` returns "request failed structural validation". It has 251 call sites across all 74 generated `*_request_from_proto` converters (`generated/conversion.rs`, generated from the frozen `fixtures/compatibility/operation-adapters-v1/riffdb-api-grpc/conversion.rs.in`). There are 9 more sites in `server.rs`: `grpc-timeout` parsing, a zero `StreamEventConsumer` wait, and `CreateCapability` modes.

The stable Rust client therefore reports `Protocol(MissingPublicErrorDetails)` for, among others, an `ApplyContractMigration` whose bundles do not decode. That was observed against a real daemon. The status still says nothing a caller can act on.

Application (`riffdb.app.v1`) RPCs already return a typed `ApplicationError` `InvalidRequest` at both layers: the decoder branch, and `status_from_application_boundary`. The generated Go, Python and TypeScript bindings are application-only by `scripts/check-application-boundary`, so no first-party non-Rust client sees the details-free form. Raw gRPC callers do.

Authentication, database selection and readiness admission run before either layer. An unauthenticated corrupt frame already returns `UNAUTHENTICATED`, and a request to a database that is not ready returns `StorageUnavailable`.

## Decision

1. **One typed error.** Every structural rejection on a `riffdb.v1` RPC returns `PublicError::validation` with exactly one `ValidationIssue::new(ValidationCode::InvalidValue, ValidationPath::root())`. This covers the strict decoder's non-application branch, `invalid_request()`, and the `server.rs` sites. It is encoded through `status_from_public_error`: `INVALID_ARGUMENT`, `grpc-message` "request validation failed", and checked details. The shape is the one a reused audit `request_id` already returns. No `PublicErrorKind`, `ValidationCode`, registry entry or proto field is added.
2. **One constructor.** `crates/riffdb-api-grpc/src/error.rs` owns a single `structural_validation_status()`. The decoder and `invalid_request()` both call it. The server-side `INVALID_MESSAGE` and `INVALID_REQUEST_MESSAGE` statuses are removed. The client-side codec in `riffdb-proto` is unchanged.
3. **Fixed content.** The issue is always the same: code `InvalidValue`, empty path. It never names the field, field number, wire offset, length, count, or the reason the bytes failed. The details bytes are identical for every structural rejection on every RPC. Field-level paths are out of scope: `ValidationPath` addresses contract fields by `FieldId`, not protocol fields, and a protocol path would need its own accepted decision.
4. **Order unchanged.** Authentication, database selection and readiness admission still run first. An unauthenticated or not-yet-admitted caller learns nothing about whether its body was valid.
5. **Application RPCs unchanged.** `riffdb.app.v1` RPCs keep their `ApplicationError` `InvalidRequest` envelope at both layers.
6. **Recovery.** Validation's registry recovery is caller correction. No retry helper retries it, and the Rust client returns `ClientError::Public` with kind `Validation` without client changes.
7. **Compatibility.** No proto, durable byte or registry value changes. For a structural rejection on a `riffdb.v1` RPC, `grpc-message` changes and details appear. A caller that matched the old message text breaks. That is allowed before 1.0 and is stated in the release notes. No first-party client could classify the old form.
8. **Documentation.** `docs/reference/ERRORS.md` states that a structurally invalid request returns this validation error and that its content is fixed. `docs/getting-started/APPLICATION-ERRORS.md` keeps emergency internal containment as the server's only details-free error after authentication.
9. **Tests and fixtures that change, and why.**

- `offline_maintenance_structural_invalidity_is_generic_and_closed` asserts empty details. It lives in `crates/riffdb-api-grpc/src/generated/conversion.rs` and in its frozen source, `fixtures/compatibility/operation-adapters-v1/riffdb-api-grpc/conversion.rs.in`. It changes to assert the one fixed validation error. "Generic and closed" still holds; the error is now typed. The frozen fixture changes because it is the generator's source for `invalid_request()`. `./scripts/generate-operation-adapters` regenerates the output and rewrites that file's hash line in `fixtures/compatibility/public-adapter-freeze-v1.tsv`.
- `tests/grpc/grpc_end_to_end.rs`, the strict server decode test for Execute: the 4,097-component, malformed packed-float and duplicate-oneof cases assert "invalid protobuf message" with empty details. They change to the validation status. The 4,096-component acceptance cases do not change.
- `crates/riffdb-api-grpc/src/codec.rs` gains a unit case for the non-application branch next to `application_codec_rejection_uses_the_application_envelope`, which does not change.
- These do not change: the `UNAUTHENTICATED` corrupt-frame cases in `tests/grpc/grpc_end_to_end.rs`; the deadline, cancellation and response-too-large statuses; and `impossible_service_conversion_uses_only_emergency_internal_framing`.

10. **Requirements and acceptance.** This record keeps no deferred obligation, because no proof exists at acceptance. Each planned proof is a pending requirement owned by WP-990, `SVE-001` to `SVE-006`, with wording and planned proof names in `docs/architecture/STRUCTURAL-VALIDATION-PENDING-REQUIREMENTS.md`, whose text at the accepted revision is part of this record. The acceptance commit follows that annex's mechanics: it registers `SVE-*` in SPEC Appendix E and adds the identifiers to `SPEC.md` section 11.3 with that wording, to `requirements` here and to WP-990's `requirements`; until then none of them appears in any of those files. WP-990 cannot close without a `req:` tag for each on a public-boundary test or, for `SVE-005`, on the script `./scripts/ci-all` runs.

### Amendment 1: authentication precedes readiness admission (accepted 2026-12-05)

Decision 4 runs authentication, database selection and readiness admission
first, but leaves their order open. On gRPC, readiness admission runs before
authentication. Take a `riffdb.v1` or `riffdb.app.v1` call that has no
credential, or one the database cannot authenticate. If the lifecycle withholds
the operation, the call gets `StorageUnavailable`; if it admits it, the call gets
`UNAUTHENTICATED`. An anonymous `Execute` therefore tells a `Ready`
database apart from one still awaiting its first contract (`DeploymentRequired`).
ADR-0062 Amendment 3 closed this for offline maintenance only. REST and hosted
MCP already authenticate before giving any lifecycle answer. The database
selector has the same gap (decision 5). Maintainer decisions, 2026-12-05:
authenticate before readiness, as etcd and the Kubernetes API server answer
401 first, and treat a selector that selects no database the same way.

1. **Authenticate first.** Some routes have a security context: a database in
   `DeploymentRequired`, `Ready` or `Exhausted`, including a `Ready` database
   whose runtime is not routing yet. On those routes, every `riffdb.v1`,
   `riffdb.app.v1`, offline-maintenance and contract-migration RPC
   authenticates its caller before readiness admission.
   - A caller with no credential, or with one that cannot be authenticated, gets
     `UNAUTHENTICATED`. The status is the same in every one of those stages:
     the same code, the fixed message, and the same details (none for
     `riffdb.v1`, the existing envelope for `riffdb.app.v1`).
   - An authenticated caller then gets the admission answer it gets today:
     `StorageUnavailable`, ADR-0062 Amendment 1's `ContractMismatch`, or the
     operation.
2. **No security context: unchanged.** In some states the gRPC route has no
   security context:
   `BootstrapRequired` and `BootstrapInFlight` (no normal credential exists
   until bootstrap commits), `InitializingValidation`, `Stopped`, a database
   whose store is offline for maintenance, and recovery mode. These keep
   answering `StorageUnavailable` before authentication. The bootstrap
   `CreateCapability` keeps its own path, and so does recovery restore
   (ADR-0050, uniform denial).
   - **What an anonymous caller can distinguish.** On gRPC, one bit per
     selected database: whether it accepts authenticated requests now. It cannot tell
     `BootstrapRequired` from starting, stopping or offline maintenance. It
     cannot tell `Ready`, `DeploymentRequired` and `Exhausted` apart.
   - **Why that is acceptable.** The bit is what a failing readiness probe, or a
     listener that is not yet accepting, already shows an observer. It names no
     contract, tenant, data, version or stage. Bootstrap needs the bootstrap
     secret, and the bit does not help obtain it. A server that cannot yet
     authenticate cannot answer `UNAUTHENTICATED` truthfully either.
3. **Authentication stays read-only and receipt-free.** It checks the
   credential against current capability facts. It writes no receipt, durable
   service audit, idempotency record or other durable state. A refused
   credential leaves only the existing bounded transport-security telemetry
   (`MCP-046`).
4. **Surfaces.**
   - **gRPC:** decisions 1 and 2 apply to every service.
   - **MCP stdio:** it calls gRPC and inherits the order.
   - **REST and hosted MCP:** they already authenticate before any lifecycle
     answer, in every stage they serve. Decision 1 now requires it.
   - **Health:** stays unauthenticated where Kubernetes needs it. With no
     credential, no request id and no database metadata, `Health` returns the
     constant restricted result in every stage: alive, not ready, lifecycle
     unspecified. `GET /v1/health` with no `Authorization` returns
     `{"status":"alive"}`. Neither reveals more than `NET-008` allows. The Helm
     readiness probe already authenticates with its own credential and is
     unchanged.
5. **A selector that selects no database is an authentication failure.** This
   amends ADR-0063's "Routing before authentication". Selection still runs
   first, because each database has its own authenticator, but ADR-0063's
   "existence-blind" failure is not blind today. On gRPC every selector
   failure answers `StorageUnavailable`, while a known alias with no
   credential answers `UNAUTHENTICATED`. Hosted MCP answers 404 against 401.
   An anonymous caller can therefore list a process's aliases. REST already
   answers 401 for both.
   - **The rule.** A request whose `riffdb-database` selector selects no
     database gets the answer that a known alias with no credential gets on
     a serving route. No credential can authenticate against a database that
     is not selected. This covers a selector that is absent while several
     databases are configured, one that is duplicated, a malformed one, and
     an unknown one. The answer is gRPC `UNAUTHENTICATED` with the fixed
     message and no details, or HTTP 401 with the existing body on REST and
     hosted MCP.
   - **A malformed alias also gets `UNAUTHENTICATED`, not
     `INVALID_ARGUMENT`.** It answers `StorageUnavailable` today, not
     `INVALID_ARGUMENT`. The Kubernetes API server and etcd authenticate before
     they validate a request, so an anonymous malformed request gets 401
     there too. Decision 4 says the same here: an unauthenticated caller
     learns nothing about whether its request was valid. A separate syntax
     answer would also separate "malformed" from "unknown", and it would help
     no first-party caller. The Rust and Python SDKs, the CLI and stdio MCP
     build the selector from a validated `DatabaseAlias`, so they refuse a
     malformed alias locally with a typed error before sending.
   - **What remains distinguishable.** A known alias whose database has no
     security context (decision 2) still answers `StorageUnavailable`, so its
     existence shows while that database cannot authenticate: before
     bootstrap, while starting or stopping, during offline maintenance, and in
     recovery. Answering `UNAUTHENTICATED` there would tell that database's
     own clients a non-retryable failure during a transient state. A
     single-database process has no alias to probe.
   - Decision 4 otherwise stands: an unauthenticated caller learns nothing
     about its body.
6. **ADR-0062 Amendment 3.** Its reason, that answering before authentication
   tells an anonymous caller the database's lifecycle state, now applies to
   every route. Amendment 3 stays as accepted, as the maintenance case of
   decision 1.
7. **SPEC.** No requirement changes. `NET-008` already says readiness requires
   authenticated authority, and this amendment makes gRPC meet it.
8. **Interface safety.** No field, flag or configuration is added, and no
   caller can choose the order. The change only reduces how many answers an
   anonymous caller can tell apart.
9. **Proof.** `anonymous_callers_cannot_tell_serving_lifecycle_stages_apart` in
   `tests/grpc/`, tagged `NET-008`. Against a real daemon under production
   durability, it brings one database through `BootstrapRequired`,
   `DeploymentRequired` and `Ready`. In each stage it sends each probe with no
   credential and with an unissued credential. The probes:
   - gRPC: `Execute`, `GetEntity`, `Stats`,
     `CreateOfflineBackup`, `RestoreOfflineBackup`, `CheckContractMigration`
     and one `riffdb.app.v1` command;
   - REST: one command `POST`;
   - hosted MCP: `tools/list`;
   - health: the anonymous gRPC `Health` and `GET /v1/health`.

   The daemon hosts two databases, so the selector cases are real. Each gRPC,
   REST and hosted MCP probe is also sent with an unknown alias, a malformed
   alias, a duplicated selector and no selector.

   The test requires:
   - In `DeploymentRequired` and `Ready`, each probe's answer is byte-identical
     (code, message and details, or HTTP status and body) and is
     `UNAUTHENTICATED` or 401.
   - Every selector case answers exactly as the known alias does with no
     credential and with an unissued one, in every stage.
   - In `BootstrapRequired`, the gRPC probes to the known alias answer
     `StorageUnavailable`.
   - The health answers are constant across all three stages.
   - Nothing was written: no receipt, and an unchanged commit sequence.

   It is RED on main for `Execute` in `DeploymentRequired`, and for an
   unknown alias on gRPC and hosted MCP.
10. **Tests that change, and why.** `hosted_mcp_selects_a_named_database_before_authentication`
    in `tests/server_configuration/server_configuration.rs` expects 404 for
    the absent, duplicated, malformed (`INVALID`) and unknown selectors. Those
    four cases change to 401 with the same body as `alpha` with no credential,
    by decision 5. The gRPC route tests change wherever they expect
    `StorageUnavailable` for a selector that selects no database.

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):** the change adds no request field and no way to opt out. A caller can't choose or suppress the error. Redaction is the main risk, and decision 3 closes it: the details are one constant byte string carrying no request byte and nothing about where or why decoding failed, so they can't be used to probe the wire validator field by field. Because authentication and admission come first (decision 4), an unauthenticated caller can't use the error to test bodies. Logging, metrics and MCP text are untouched; MCP keeps its own JSON Pointer diagnostics.
- **Scale:** the error is built from constants once per rejected request, after the existing bounded decode. There is no allocation proportional to the request, and no new state.

## Checks

- The real-daemon proofs of `SVE-001` to `SVE-004` and `SVE-006`, run with an authenticated raw-bytes `tonic::client::Grpc` codec over TLS. The generated stubs in `riffdb_api_grpc` validate outbound messages and would refuse these bodies before sending them.
- `scripts/check-structural-validation-vectors`, the second-language proof of `SVE-005`. The Rust proof writes the captured details bytes as a golden fixture under `fixtures/proto/`. The script, in Ruby like the other generators, decodes them with `protoc --decode=riffdb.v1.PublicError` and asserts kind, the issue, an empty path, and that the sentinel is absent. It is wired into `./scripts/ci-all`.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
