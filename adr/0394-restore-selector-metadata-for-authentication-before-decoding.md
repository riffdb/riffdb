---
adr: "0394"
title: Restore Selector Metadata for Authentication Before Decoding
status: proposed
tier: surface
date: 2026-11-23
accepted: null
acceptance: null
requires: [ADR-0391, ADR-0050, ADR-0203, ADR-0389]
amends: []
supersedes: []
requirements: [API-001]
packages: [WP-995]
# No deferred obligation: no proof exists before building. Each planned proof
# is a pending requirement RSL-001..RSL-006 owned by WP-995, worded in
# docs/architecture/RESTORE-SELECTOR-PENDING-REQUIREMENTS.md and added to
# SPEC.md, this record and the package by the acceptance commit.
obligations: []
review_triggers:
  - A restore RPC decodes its body, parses grpc-timeout, or returns a structural validation error before the credential is verified on the path the selector selects.
  - A restore is admitted or authenticated for an operation id or input hash other than the one an admitted retry or recovery input names, or a selector widens what the lifecycle admits.
  - Recovery mode fetches the current-database security context or calls the current-database authenticator.
  - A selector refusal differs by lifecycle mode, database state, backup existence, or selector content.
  - The selector value or any of its fields reaches a log, trace, metric, public error, or MCP text.
---
# ADR-0394: Restore Selector Metadata for Authentication Before Decoding

## Context

Accepted ADR-0391 decision 4 requires every authenticated `riffdb.v1` RPC to verify its credential before it validates the request body. `RestoreOfflineBackup` and `RestoreArchivedBackup` cannot: the body's operation id, input hash and backup name select which verification may run. A ready database authenticates against current state exactly once. A restore retry (ADR-0050, `AwaitingRestoreRetry`) authenticates with the retry authenticator only for the exact interrupted operation id and input hash. Recovery mode never authenticates against current state; the maintenance driver verifies the retained bearer against the configured target when readable and otherwise the named backup (`preauthorize_recovery_restore`, `crates/riffdb-server/src/maintenance_driver.rs`). The handlers in `crates/riffdb-api-grpc/src/server.rs` therefore decode the body, then admit and authenticate. Pre-admission checks only that a bearer is present.

WP-990 tried to choose the authenticator from lifecycle state alone and broke `archive_restore_retry_authenticates_only_exact_archive_input`, `archive_recovery_rpc_has_no_current_authentication_or_ordinary_fallback`, `recovery_mode_exposes_only_restore_and_performs_no_current_authentication` and `ready_offline_maintenance_uses_one_shared_service_and_exact_current_authentication`. WP-990 ships with the restore RPCs documented as a known exception to decision 4. On 2026-11-23 the maintainer ruled that restore requests carry the selecting values in a metadata entry. The server admits and verifies from that entry before decoding, then requires the decoded body to equal it.

## Decision

1. **The entry.** Each restore request carries exactly one gRPC binary metadata entry, `riffdb-restore-selector-bin`. Its decoded value is the canonical V1 selector, at most 180 bytes:
   - byte 0: version `0x01`;
   - byte 1: kind, `0x01` for `RestoreOfflineBackup` or `0x02` for `RestoreArchivedBackup`;
   - 16 bytes: the operation id, as `OfflineMaintenanceOperationId::into_bytes`;
   - 32 bytes: the input hash, as `offline_maintenance_input_hash` or `archive_restore_input_hash` computes it in `riffdb-types`;
   - one length byte from 1 to 64, then the backup name bytes, which must pass `BackupNameV1::new`;
   - kind `0x02` only: one length byte from 1 to 64, then the archive name bytes, which must pass `ArchiveNameV1::new`.

   Nothing may follow. Every field is fixed-width or length-prefixed and the name checks are exact, so each selector has exactly one encoding, and decoding then re-encoding reproduces the bytes. The selector carries no stop and no confirmation; the input hash binds them. The server accepts only version `0x01`; any other version needs a new ADR. One type, `RestoreSelectorV1`, with the key constant beside `DATABASE_METADATA_KEY` in `riffdb-proto`, owns the encoder, the decoder and the derivation from a restore request message. Its `Debug` output is redacted. The client and the server share it, so no second definition exists.
2. **Refusal before authentication.** These all return `UNAUTHENTICATED` with the fixed message "authentication failed" and no details: an absent entry; more than one entry; a value that is not base64, or whose encoded form exceeds 240 bytes (checked before decoding); a wrong version; a kind that does not match the RPC path; a wrong length; trailing bytes; and an invalid operation id or name. This is SPEC's existing pre-authentication framing exception, and it is byte-identical to the response for a missing bearer. The selector is parsed after the bearer form is checked and before database selection. So the refusal never depends on lifecycle mode, database state or backups, and it makes no admission, fetches no security context, calls no authenticator and runs no recovery verification.
3. **Order.** The gRPC ingress layer runs the following steps in its own future, before the inner service decodes the body. The handler then takes their result from the pre-admitted state.
   1. Check the bearer form: one `authorization` entry and no bootstrap entry. Then parse the selector (decision 2).
   2. Select the database.
   3. Admit with the selector's operation id and input hash, in today's order. First ready `admit_offline_maintenance(RestoreBackup { .. })`, then `admit_restore_retry`, then `admit_recovery_restore`. Exactly one may answer. If none answers, return `StorageUnavailable` as today, without authenticating.
   4. Verify the credential.
      - **Ready:** take `security_context()` and authenticate and retain the bearer once. The handler does not authenticate again.
      - **Retry:** take `restore_retry_security_context()` and authenticate and retain once, for that exact operation id and input hash only.
      - **Recovery:** fetch no security context and call no current-database authenticator. Retain the bearer and pass it with the selector to the new `RecoveryOfflineMaintenanceApplication::verify_restore_credential` (decision 5).
   5. Parse `grpc-timeout`, keeping WP-990's order. The server's maximum request duration bounds the recovery verification.

   Only then is the body decoded and converted. A structural failure returns ADR-0391's fixed validation error. A restore handler that finds no pre-admitted restore state refuses with `UNAUTHENTICATED`.
4. **The body must equal the selector.** After conversion, the handler rebuilds the selector from the checked request: the kind from the path, the operation id, the input hash the service DTO computes from the body, and the names. The rebuilt selector must be byte-equal to the received one. If it is not, the handler returns ADR-0391's fixed validation error. It invokes no service, drops the retained credential and the recovery proof, and writes no receipt. The selector chooses only which admission and verification run, and only with the exact identity it names. The service receives only the input whose identity was admitted and verified.
5. **Recovery verification before decoding.** The daemon serves `verify_restore_credential` through the recovery port, under the custody ADR-0389 decision 6 gives a recovery attempt. The step is read-only. It reads the receipt for the operation id and selects the check that the driver selects today for that receipt state:
   - a published or terminal receipt uses `authorize_published_recovery_retry`, with today's backup-fallback flag for each RPC;
   - otherwise both RPCs use `preauthorize_recovery_restore`: the configured target's authorization snapshot when it is readable, then the named backup's read-only snapshot.

   For `RestoreArchivedBackup`, that second case checks the named base backup before decoding. Today the archive path checks only a readable live target before staging. A receipt whose input does not match the selector takes the second check, and after decoding the driver returns today's input-mismatch failure. A missing or unreadable backup and a refused credential both return the `AuthorizationDenied` that recovery returns today (F-42), so backup names stay indistinguishable. Success yields a move-only, redacted `RecoveryRestoreCredentialProof` bound to the selector and holding the retained bearer. `RecoveryRestore*Invocation::from_restricted_grpc` takes the proof instead of a bare credential and refuses a request that does not match it. The step writes no receipt and stages nothing. The driver's checks on the decoded request are unchanged, including ADR-0050's staged authentication after full validation. The proof is therefore an extra gate before decoding: a forged proof grants nothing.
6. **Redaction.** The selector value and its fields never reach a log, trace, metric, public error, or MCP text. Every refusal in decisions 2 to 5 is a constant status that carries no selector or body bytes.
7. **Clients.**
   - **Rust client:** both restore methods, the raw unary call and `*_with_retry`, derive the selector from the exact outbound message after `validate_outbound` and attach exactly one entry. No API sets or overrides the selector, and `CallMetadata` has no free-form entries. `scripts/generate-operation-adapters` emits this code, so the frozen `fixtures/compatibility/operation-adapters-v1/riffdb-client-rust/client.rs.in` changes and its hash in `public-adapter-freeze-v1.tsv` is refreshed.
   - **CLI:** `riffdb backup restore` and `riffdb storage restore` call the `*_with_retry` methods. `app.rs.in` and the generated `app.rs` do not change, and `./scripts/check-generated` proves that.
   - **Other SDKs:** the Go, Python and TypeScript bindings are application-only by `scripts/check-application-boundary`, and none of them exposes restore. MCP and HTTP ingress expose no restore; ADR-0203 registers the maintenance RPCs as gRPC-only.
8. **Compatibility.** This is a breaking change before 1.0, which is allowed. A raw gRPC caller, or an older Rust client or CLI, that omits the entry receives `UNAUTHENTICATED` from a new server. A new client still works with an older server, which ignores the entry. No proto, durable byte or registry value changes, and no data migrates: the offline upgrade path is the existing database. WP-995 makes these documentation changes:
   - the release notes gain a breaking entry naming the entry and its layout, and lose WP-990's known-limitation sentence;
   - `docs/reference/ERRORS.md` loses its restore exception, leaving the `Health` probe as the one exception to decision 4;
   - `docs/backup-restore.md` documents the entry and its layout for raw gRPC callers.
9. **Tests that change, and why.**
   - The four tests named in the context attach a selector built with `RestoreSelectorV1` and keep every assertion. The four changed-input cases in `archive_restore_retry_authenticates_only_exact_archive_input` send selectors derived from their changed bodies. They are still not admitted, and no authenticator call is made. The test gains one case: an admitted selector with a changed body authenticates once, returns the validation error and invokes no service.
   - Test fakes of `RecoveryOfflineMaintenanceApplication` implement `verify_restore_credential`.
   - The `server.rs` unit test `restore_decodes_before_all_three_exact_admission_routes` becomes `restore_selector_precedes_all_three_exact_admission_routes`. In `malformed_restore_input_reaches_neither_admission_nor_authentication`, the malformed name moves into the selector and the expected status changes from `INVALID_ARGUMENT` to `UNAUTHENTICATED`. It still records no admission and no authentication.
   - In WP-990's `authentication_precedes_structural_validation`, the restore cases that pin the known limitation change to assert decision 3.
10. **Requirements and acceptance.** This record keeps no deferred obligation, because no proof exists when it is accepted. Each planned proof is a pending requirement owned by WP-995, `RSL-001` to `RSL-006`. Their wording and planned proof names are in `docs/architecture/RESTORE-SELECTOR-PENDING-REQUIREMENTS.md`, whose text at the accepted revision is part of this record. The acceptance commit follows that annex's mechanics; until then no `RSL` identifier appears in `SPEC.md`, in this record or in the package. WP-995 depends on WP-990. It cannot close without a `req:` tag for each requirement on a public-boundary test. Each real-daemon test is written first and fails against WP-990's head with the symptom the annex names.

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):** the selector cannot skip authentication. Every mode verifies the credential before the body is read. The lifecycle, not the selector, chooses the mode, in the fixed ready, retry, recovery order. A selector can only narrow admission to the exact identity it names, and decision 4 binds the body to that identity. Malformed selectors are refused identically in every mode (decision 2). It cannot probe for backups either: decision 5 returns one `AuthorizationDenied` whether the backup is missing or the credential is refused. One limit remains, and it is unchanged from today. In retry mode, a caller who already knows the exact 16-byte operation id and 32-byte input hash of the interrupted restore sees `UNAUTHENTICATED` for a bad bearer, where any other selector sees `StorageUnavailable`. Ready and not-ready are already public through every other RPC. Neither client lets an application or operator write the selector or omit it, and restore is not application-facing.
- **Scale:** the selector is at most 180 bytes and is parsed once, before anything else is allocated per request. Recovery verification opens at most the two read-only authorization snapshots the driver opens today. It runs under the existing inbound permits and the single recovery custody, so an unauthenticated flood cannot do more storage work than one restore attempt does today.

## Checks

- The real-daemon RED-then-GREEN proofs of `RSL-001` to `RSL-004` and `RSL-006`, using raw-bytes calls for selector framing and the Rust client and CLI processes for end-to-end restores.
- `RSL-005`: golden selector vectors under `fixtures/proto/`, which the Rust client and `RestoreSelectorV1` must reproduce byte for byte.
- `./scripts/check-generated`, `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
