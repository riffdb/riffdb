# Restore selector pending requirements

Annex to proposed ADR-0394. The text of this page at the revision the
maintainer accepts is part of that record. Until then the `RSL` identifiers
below are pending: they are not in `SPEC.md`, in the record's `requirements`
or in any package's `requirements`. The record keeps no deferred obligation,
because no proof exists before building; each proof is instead a requirement
owned by WP-995, which cannot close without a `req:` tag on a public-boundary
test (`tests/**`, `crates/*/tests/**`) (`docs/CONTRIBUTING.md`, "Obligations
and requirement tags"). Each entry names, after its owner, the test the record
planned as its proof and the symptom it shows against WP-990's head (RED);
the name and symptom are guidance for the package, not part of the
requirement. The prefix `RSL` occurs nowhere in `SPEC.md`.

## Acceptance-commit mechanics

The ADR-0394 acceptance commit touches only `adr/**`, `work_packages.yaml` and
`SPEC.md`, and does all of the following together:

1. Sets ADR-0394 `status: accepted`, `accepted:` and `acceptance:`, adds
   `RSL-001` to `RSL-006` to its `requirements`, and regenerates the index.
2. Adds a subsection `### Restore selector (ADR-0394)` at the end of SPEC
   section 11.3, after `### Structural validation errors (ADR-0391)`, holding
   section 1's requirements and taking only the text after the colon (the
   parenthesised owner, planned proof and symptom are not copied), and the row
   `` | `RSL-*` | Restore selector metadata and authentication before decoding for restore RPCs | ``
   after the `SVE-*` row of Appendix E, without which
   `check-requirement-coverage` treats the identifiers as unknown.
3. Adds each identifier to WP-995's `requirements`.

The record states no amendment of existing SPEC text. `./scripts/check-adr-obligations`
then passes because the record declares no obligation, and
`./scripts/check-requirement-coverage` passes because every new identifier is
claimed by an open package. A later commit marks this page superseded by
`SPEC.md`.

## 1. Requirements

- `RSL-001` (WP-995; `a_ready_restore_verifies_the_bearer_before_reading_the_body`;
  RED: `INVALID_ARGUMENT`): Over a real ready daemon, `RestoreOfflineBackup`
  and `RestoreArchivedBackup` with a well-formed `riffdb-restore-selector-bin`
  entry, a structurally invalid body and a refused bearer MUST return
  `UNAUTHENTICATED` with the fixed message and no details; with an accepted
  bearer the same body MUST return the ADR-0391 validation error and write no
  receipt.
- `RSL-002` (WP-995; `a_restore_retry_verifies_only_the_exact_selected_input_before_the_body`;
  RED: `INVALID_ARGUMENT`): Over a real daemon awaiting an interrupted
  restore's retry, a selector naming that operation id and input hash with a
  refused bearer and an invalid body MUST return `UNAUTHENTICATED`; a selector
  naming any other operation id or input hash MUST return `StorageUnavailable`
  without verifying the bearer; and an accepted bearer whose body differs from
  its selector MUST return the ADR-0391 validation error, leave the receipt
  unchanged and keep the retry admitted, after which the exact retry with a
  matching body MUST complete.
- `RSL-003` (WP-995; `recovery_restore_verifies_against_the_named_backup_before_the_body`;
  RED: `INVALID_ARGUMENT`): Over a real daemon in recovery mode, for both
  restore RPCs, a selector with a refused bearer and an invalid body, and a
  selector naming a missing backup with any bearer, MUST both return the same
  `AuthorizationDenied` before the body is decoded; an accepted bearer with an
  invalid body MUST return the ADR-0391 validation error and stage nothing;
  and an accepted bearer with a matching body MUST restore as before.
- `RSL-004` (WP-995; `malformed_restore_selectors_are_refused_identically_before_authentication`;
  RED: the call is accepted or returns `INVALID_ARGUMENT`): Over a real daemon
  in each of ready, retry and recovery mode, a restore with an absent,
  duplicated, non-base64, oversized, wrong-version, wrong-kind, truncated,
  trailing-byte or invalid-name selector MUST return `UNAUTHENTICATED` with
  byte-identical status and no details, MUST NOT verify the bearer (the
  daemon's authentication telemetry is unchanged) and MUST write no receipt.
- `RSL-005` (WP-995; `restore_selector_vectors_match_the_golden_fixture`;
  RED: the fixture or type does not exist): `RestoreSelectorV1` MUST encode
  the golden vectors under `fixtures/proto/` for both kinds byte for byte,
  decode them back to equal values, refuse every malformed vector, and the
  stable Rust client MUST attach exactly that encoding as its only
  `riffdb-restore-selector-bin` entry on both restore methods.
- `RSL-006` (WP-995; `cli_restores_carry_the_selector_end_to_end`; RED:
  `UNAUTHENTICATED` once the server requires the entry and the client does
  not send it): `riffdb backup restore` and `riffdb storage restore`, run as
  processes against a real daemon, MUST reach the restore service and return
  its typed outcome, and the four in-process admission tests named in
  ADR-0394's context MUST keep every assertion with the selector attached.
