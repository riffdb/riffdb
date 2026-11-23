---
adr: "0394"
title: Restore RPCs as a Named Exception to Authentication Before Decoding
status: accepted
tier: surface
date: 2026-11-23
accepted: 2026-11-23
acceptance: 'maintainer, in session, 2026-11-23: exact text accepted as it stands at b5ec2b485'
requires: [ADR-0391, ADR-0050, ADR-0203]
amends: [ADR-0391]
supersedes: []
requirements: [API-001, SVE-007]
packages: [WP-990]
# No deferred obligation. The one planned proof is pending requirement
# SVE-007, owned by WP-990 and worded in decision 4; the acceptance commit
# adds it to SPEC.md, this record and WP-990.
obligations: []
review_triggers:
  - A restore RPC decodes its body before refusing a request that presents no credential.
  - The exception is extended to any RPC other than RestoreOfflineBackup and RestoreArchivedBackup.
  - A restore rejection before credential verification returns anything other than UNAUTHENTICATED or ADR-0391's fixed validation error.
---
# ADR-0394: Restore RPCs as a Named Exception to Authentication Before Decoding

## Context

Accepted ADR-0391 decision 4 requires every authenticated `riffdb.v1` RPC to verify its credential before it validates the request body. `RestoreOfflineBackup` and `RestoreArchivedBackup` cannot do that without new mechanism. The operation id, input hash and backup name in the body select how a presented credential is verified, or whether it may be verified at all:
- a ready database authenticates against current state exactly once;
- an admitted restore retry (ADR-0050) authenticates with the retry authenticator, and only for the exact interrupted operation id and input hash;
- recovery mode never authenticates against current state; the maintenance driver verifies the retained bearer against the backup the body names.

WP-990 tried to choose the authenticator from lifecycle state alone. That broke the tests that encode these rules: `archive_restore_retry_authenticates_only_exact_archive_input`, `archive_recovery_rpc_has_no_current_authentication_or_ordinary_fallback`, `recovery_mode_exposes_only_restore_and_performs_no_current_authentication` and `ready_offline_maintenance_uses_one_shared_service_and_exact_current_authentication`. WP-990 then shipped with the restore RPCs documented in `docs/reference/ERRORS.md` and the release notes as a temporary exception. Carrying the selecting values outside the body would add a metadata entry and client changes. On 2026-11-23 the maintainer chose standard practice instead: no new mechanism, and a named exception.

## Decision

1. **The exception.** ADR-0391 decision 4 is amended by one named exception covering exactly `RestoreOfflineBackup` and `RestoreArchivedBackup`:
   - Both RPCs refuse a request that presents no credential with `UNAUTHENTICATED` before the body is decoded, as WP-990 implements.
   - A request that presents a credential is decoded, converted and admitted first, and its credential is then verified on the path the body selects.
   - So a present but wrong credential with a malformed body may receive ADR-0391's fixed validation error instead of `UNAUTHENTICATED`.

   Every other `riffdb.v1` RPC keeps decision 4 unchanged. The `Health` probe remains the other exception.
2. **Why it is bounded.** Both RPCs are operator-only. They are `AdminService` maintenance RPCs, registered gRPC-only by ADR-0203, and ADR-0050 gives them the administrative capability requirement. They are not application-facing: no Go, Python or TypeScript binding, MCP tool or HTTP ingress route exposes them. Admission, the per-mode authentication rules, and the driver's staged authentication are unchanged.
3. **No new surface.** No metadata entry, proto field, durable byte or registry value is added. The Rust client, the CLI and the generated adapters do not change. No new package is created.
4. **Permanent, not temporary.** WP-990's documentation already describes this behaviour. With this record, `docs/reference/ERRORS.md` and the release-notes entry state it as a permanent, named exception rather than a temporary limitation, and cite ADR-0394. WP-990 owns one pending requirement, worded here:
   - `SVE-007` (WP-990; proof: the restore case of the existing real-daemon test `authentication_precedes_structural_validation` in `tests/grpc/structural_validation.rs`): Over a real daemon, `RestoreOfflineBackup` and `RestoreArchivedBackup` with no credential and a structurally invalid body MUST return `UNAUTHENTICATED` with the fixed message and no details.
5. **Acceptance.** The acceptance commit touches only `adr/**`, `work_packages.yaml` and `SPEC.md`. It does three things:
   - sets this record's acceptance fields and adds `SVE-007` to its `requirements`;
   - appends `SVE-007`, the text after the colon, to the end of SPEC section 11.3's `### Structural validation errors (ADR-0391)` subsection, where the existing `SVE-*` row of Appendix E covers it;
   - adds `SVE-007` to WP-990's `requirements`.

   Until then `SVE-007` appears in none of those files. WP-990 tags the test with `// req: SVE-007` and updates the two documents in decision 4.

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):** no caller can use the exception to skip authentication. A request with no credential is refused before decoding. Every request with a credential still passes the same per-mode verification before any restore work. The exception reveals nothing beyond ADR-0391's constant validation error: one fixed byte string, with no field, length, request byte or reason. It reveals that only to a caller who presents some credential. It reveals nothing about backups, receipts or recovery state, which are reached only after verification. No public surface is added or widened.
- **Scale:** nothing changes. The body is decoded under the existing bounds before verification, exactly as today.

## Checks

- `authentication_precedes_structural_validation` (real daemon), tagged `SVE-007` by WP-990.
- `./scripts/check-adr-obligations`, `./scripts/check-requirement-coverage`, `./scripts/handbook check`.
