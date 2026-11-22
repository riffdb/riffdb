# Structural validation pending requirements

> **Superseded by `SPEC.md`.** ADR-0391 was accepted and `SVE-001` to
> `SVE-006` are in SPEC section 11.3, "Structural validation errors
> (ADR-0391)". WP-990 implements them. This page remains the record's annex as
> accepted.

Annex to proposed ADR-0391. The text of this page at the revision the
maintainer accepts is part of that record. Until then the `SVE` identifiers
below are pending: they are not in `SPEC.md`, in the record's `requirements`
or in any package's `requirements`. The record keeps no deferred obligation,
because no proof exists before building; each proof is instead a requirement
owned by WP-990, which cannot close without a `req:` tag on a public-boundary
test (`tests/**`, `crates/*/tests/**`) or a script wired into
`./scripts/ci-all` (`docs/CONTRIBUTING.md`, "Obligations and requirement
tags"). Each entry names, after its owner, the test or script the record
planned as its proof; the name is guidance for the package, not part of the
requirement. The prefix `SVE` occurs nowhere in `SPEC.md`.

## Acceptance-commit mechanics

The ADR-0391 acceptance commit touches only `adr/**`, `work_packages.yaml` and
`SPEC.md`, and does all of the following together:

1. Sets ADR-0391 `status: accepted`, `accepted:` and `acceptance:`, adds
   `SVE-001` to `SVE-006` to its `requirements`, and regenerates the index.
2. Adds a subsection `### Structural validation errors (ADR-0391)` at the end
   of SPEC section 11.3, after the paragraph on `AdminService.CreateCapability`
   create modes, holding section 1's requirements and taking only the text
   after the colon (the parenthesised owner and planned proof are not copied;
   `check-named-artifacts` would read a named script there as missing), and the
   row `` | `SVE-*` | Typed validation errors for structurally invalid `riffdb.v1` requests | ``
   after the `API-*` row of Appendix E, without which
   `check-requirement-coverage` treats the identifiers as unknown.
3. Adds each identifier to WP-990's `requirements`.

The record states no amendment of existing SPEC text. `./scripts/check-adr-obligations`
then passes because the record declares no obligation, and
`./scripts/check-requirement-coverage` passes because every new identifier is
claimed by an open package. A later commit marks this page superseded by
`SPEC.md`.

## 1. Requirements

- `SVE-001` (WP-990; `a_body_the_strict_decoder_rejects_gets_a_typed_validation_error`):
  Over a real daemon with an authenticated raw-bytes call, a body that fails
  strict wire decoding on `Health`, `GetCommit`, `CreateOfflineBackup` and
  `Execute` MUST return `INVALID_ARGUMENT` with checked `PublicError` details
  of kind `Validation`, exactly one issue, code `InvalidValue`, and an empty
  path, and the next valid call on the same connection MUST succeed.
- `SVE-002` (WP-990; `a_request_that_fails_conversion_gets_a_typed_validation_error`):
  Over a real daemon, a body that decodes but fails conversion
  (`ApplyContractMigration` with undecodable bundles, `CreateCapability` with
  an unspecified mode, a malformed `grpc-timeout` on `WatchNamedQuery`) MUST
  return the same status and details as the decoder rejection.
- `SVE-003` (WP-990; `the_rust_client_reports_a_rejected_migration_bundle_as_validation`):
  The stable Rust client MUST return `ClientError::Public` with kind
  `Validation` for `ApplyContractMigration` with undecodable bundles, not
  `Protocol(MissingPublicErrorDetails)`.
- `SVE-004` (WP-990; `structural_validation_errors_echo_no_request_bytes`):
  For rejected requests whose fields carry a fixed sentinel byte string,
  neither `grpc-message` nor the details bytes MAY contain the sentinel, a
  field number, a length, or a count, and every rejection's details bytes
  MUST be identical.
- `SVE-005` (WP-990; `scripts/check-structural-validation-vectors`): A
  CI-wired script MUST decode the golden details bytes captured from a real
  daemon with `protoc` against `proto/riffdb/v1`, a decoder that shares no
  code with `riffdb-proto`, and check kind, the single root `InvalidValue`
  issue, the static message, and the absence of the sentinel.
- `SVE-006` (WP-990; `application_rpc_structural_rejection_keeps_the_application_envelope`):
  An `app.v1` RPC rejected by the decoder or by conversion MUST still return
  its `ApplicationError` `InvalidRequest` envelope, byte for byte as before.
