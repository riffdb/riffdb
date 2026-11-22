---
adr: "0391"
title: Typed Validation Errors for Structurally Invalid Requests
status: proposed
tier: surface
date: 2026-11-22
accepted: null
acceptance: null
requires: [ADR-0006, ADR-0028]
amends: []
supersedes: []
requirements: [API-001]
packages: [WP-990]
obligations:
  - id: decoder-rejection-is-typed-validation
    package: WP-990
    proof: a_body_the_strict_decoder_rejects_gets_a_typed_validation_error
    says: Over a real daemon with an authenticated raw-bytes call, a body that fails strict wire decoding on Health, GetCommit, CreateOfflineBackup and Execute returns INVALID_ARGUMENT with checked PublicError details of kind Validation, exactly one issue, code InvalidValue, and an empty path. The next valid call on the same connection succeeds.
  - id: conversion-rejection-is-typed-validation
    package: WP-990
    proof: a_request_that_fails_conversion_gets_a_typed_validation_error
    says: Over a real daemon, a body that decodes but fails conversion (ApplyContractMigration with undecodable bundles, CreateCapability with an unspecified mode, a malformed grpc-timeout on WatchNamedQuery) returns the same status and details as the decoder rejection.
  - id: rust-client-reports-validation
    package: WP-990
    proof: the_rust_client_reports_a_rejected_migration_bundle_as_validation
    says: The stable Rust client returns ClientError::Public with kind Validation for ApplyContractMigration with undecodable bundles, not Protocol(MissingPublicErrorDetails).
  - id: structural-errors-echo-nothing
    package: WP-990
    proof: structural_validation_errors_echo_no_request_bytes
    says: For rejected requests whose fields carry a fixed sentinel byte string, neither grpc-message nor the details bytes contain the sentinel, a field number, a length, or a count, and every rejection's details bytes are identical.
  - id: independent-decoder-agrees
    package: WP-990
    proof: scripts/check-structural-validation-vectors
    boundary_proof: scripts/check-structural-validation-vectors
    says: A CI-wired script decodes the golden details bytes captured from a real daemon with protoc against proto/riffdb/v1, a decoder that shares no code with riffdb-proto, and checks kind, the single root InvalidValue issue, the static message, and the absence of the sentinel.
  - id: application-rpcs-unchanged
    package: WP-990
    proof: application_rpc_structural_rejection_keeps_the_application_envelope
    says: An app.v1 RPC rejected by the decoder or by conversion still returns its ApplicationError InvalidRequest envelope, byte for byte as before.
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

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):** the change adds no request field and no way to opt out. A caller can't choose or suppress the error. Redaction is the main risk, and decision 3 closes it: the details are one constant byte string carrying no request byte and nothing about where or why decoding failed, so they can't be used to probe the wire validator field by field. Because authentication and admission come first (decision 4), an unauthenticated caller can't use the error to test bodies. Logging, metrics and MCP text are untouched; MCP keeps its own JSON Pointer diagnostics.
- **Scale:** the error is built from constants once per rejected request, after the existing bounded decode. There is no allocation proportional to the request, and no new state.

## Checks

- The real-daemon proofs in the front matter, run with an authenticated raw-bytes `tonic::client::Grpc` codec over TLS. The generated stubs in `riffdb_api_grpc` validate outbound messages and would refuse these bodies before sending them.
- `scripts/check-structural-validation-vectors`, the second-language proof. The Rust proof writes the captured details bytes as a golden fixture under `fixtures/proto/`. The script, in Ruby like the other generators, decodes them with `protoc --decode=riffdb.v1.PublicError` and asserts kind, the issue, an empty path, and that the sentinel is absent. It is wired into `./scripts/ci-all`.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/handbook check`.
