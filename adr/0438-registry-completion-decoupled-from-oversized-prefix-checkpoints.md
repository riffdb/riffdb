---
adr: "0438"
title: Registry Completion Decoupled From Oversized Prefix Checkpoints
status: accepted
tier: guarantee
date: 2026-12-23
accepted: "2026-12-23"
acceptance: 'maintainer, in session, 2026-12-23: "yes"'
requires: [ADR-0275, ADR-0182, ADR-0379]
amends:
  - ADR-0275 Decision 4, by allowing required current-registry completion to publish as a bounded single-mutation RecordRegistry receipt when the optional validated-prefix checkpoint head delta exceeds MAX_CHANGELOG_FRAME_BYTES or MAX_CHANGELOG_FRAME_ENTRIES.
supersedes: []
requirements: [REC-005, REC-006, STO-030, REP-005]
packages: [WP-975]
obligations:
  - id: OBL-0438-1
    package: WP-975
    proof: registry_completion_succeeds_when_prefix_head_delta_exceeds_frame_limit
    says: 'When a newly stamped history_incarnation finishes complete startup validation and the optional ValidatedPrefixEntityHeads delta exceeds MAX_CHANGELOG_FRAME_BYTES, registry completion commits a bounded single-mutation RecordRegistry receipt under ChangelogAttributionV3::ValidatedPrefixCheckpoint, records checkpoint_write_failures, passes offline integrity scrub, and admits bounded-dirty startup on subsequent reopen.'
review_triggers:
  - Registry completion is again coupled fatally to the optional validated-prefix entity-head delta size.
  - A registry-only completion receipt is written without the exact CompleteRegistryValidation proof, prior_registry preimage, or durable_commit_epoch check.
  - Any public request, CLI flag, or configuration option lets an application or operator request completion or skip startup validation.
---
# ADR-0438: Registry Completion Decoupled From Oversized Prefix Checkpoints

## Context

Under `ADR-0275` Decision 4, `RedbStructuralEvidenceSession::finish` publishes
the `StoredRecordRegistryV3::Completed` witness for a newly validated
`(database_id, history_incarnation, registry_digest)` inside the same atomic
`AuthoritativeTransactionV3` receipt (`ChangelogAttributionV3::ValidatedPrefixCheckpoint`)
as the optional `ValidatedPrefixCheckpoint` and all changed
`ValidatedPrefixEntityHeads` rows (`write_completed_registry_checkpoint`), and
treats any failure of that combined write as fatal (`REC-005`, `REC-006`,
`STO-030`, `REP-005`).

During long-running multi-node endurance qualification (`WP-975`), a primary
accumulated more than 123,000 entity-head transitions between prefix
checkpoints and then failed over via a `Fork` promotion (which mints a new
`history_incarnation`). Both promoted designees passed full cutover,
reconciliation, retirement, and startup structural/catalog validation, then
failed fatally inside `session.finish` with `StorageErrorKind::LimitExceeded`
because `plan_checkpoint_head_changes` exceeded `MAX_CHANGELOG_FRAME_BYTES`
(`32 MiB`) for one receipt. Coupling a bounded ~100-byte registry-completion
witness to an unbounded population-sized optional checkpoint delta makes `Fork`
promotion impossible for any populated database past ~120,000 changed entities.

## Decision

1. Amend `ADR-0275` Decision 4: `write_completed_registry_checkpoint` continues
   attempting the combined `ValidatedPrefixEntityHeads` + `RecordRegistry` +
   `ValidatedPrefixCheckpoint` receipt first, preserving byte-exact behavior on
   all normal-sized deltas.
2. When planning or encoding that combined receipt returns
   `StorageErrorKind::LimitExceeded` (the optional entity-head delta exceeds
   `MAX_CHANGELOG_FRAME_BYTES` or `MAX_CHANGELOG_FRAME_ENTRIES`), the native
   completion owner falls back to committing a single-mutation
   `AuthoritativeTransactionV3` under
   `ChangelogAttributionV3::ValidatedPrefixCheckpoint` containing only the
   `AuthoritativeNamespaceV1::RecordRegistry` replacement planned by
   `CompleteRegistryValidation::plan_registry_mutation`, and records the skipped
   optional prefix checkpoint via `SharedRedb::note_checkpoint_write_failure()`.
3. The registry-only fallback keeps every `ADR-0275` Decision 3 and 4 safety
   precondition unchanged: it requires the sealed `CompleteRegistryValidation`
   proof from a clean exact-end complete validation pass, verifies
   `durable_commit_epoch`, checks the exact `prior_registry` before-image and
   `(database_id, history_incarnation, current_record_registry_digest)` binding,
   and commits exclusively through `PreparedImmediateReceipt::apply` and
   `PreparedImmediateReceipt::commit`.
4. No durable encoding, Protobuf schema, table layout, catalog digest, or
   receipt attribution changes. A single-mutation `RecordRegistry` receipt under
   `ChangelogAttributionV3::ValidatedPrefixCheckpoint` is already accepted by
   `AuthoritativeTransactionV3::new_for_catalog`, follower apply, and retained
   validation; subsequent reopens of that incarnation qualify for `ADR-0275`
   Decision 6 bounded-dirty startup without requiring a prefix checkpoint.
5. Non-`LimitExceeded` failures during registry completion remain fatal and
   fail closed, preserving all corruption, epoch-mismatch, and custody checks.

## Options considered

1. **Multi-transaction chunked `ValidatedPrefixEntityHeads` streaming:** adds
   partial-snapshot states and multi-commit rollback complexity solely for an
   optional optimization that `ADR-0275` already makes unnecessary for bounded
   startup; rejected.
2. **Make `write_completed_registry_checkpoint` non-fatal and skip registry
   completion on `LimitExceeded`:** would leave promoted primaries permanently
   ineligible for `ADR-0275` bounded-dirty startup and force complete population
   walks on every subsequent restart; rejected.
3. **Fallback to bounded 1-mutation `RecordRegistry` completion on
   `LimitExceeded`:** selected. Keeps combined receipts on normal stores,
   guarantees $O(1)$ completion size on arbitrarily large populations, requires
   zero format changes, and preserves `ADR-0275` bounded-dirty startup.

## Consequences

- `Fork` promotion and post-incarnation startup completion never fail with
  `LimitExceeded` regardless of how many entities changed since the previous
  prefix checkpoint.
- Promoted primaries with oversized head deltas retain `ADR-0275` bounded-dirty
  startup eligibility on subsequent restarts while accurately counting the
  skipped optional prefix checkpoint in `checkpoint_write_failures`.
- Multi-transaction prefix-checkpoint streaming remains deferred unless a
  future workload requires fresh prefix-head snapshots above 32 MiB.

## Standing design tests

- **Interface safety:** no public API, CLI flag, config field, or contract
  construct is added; callers cannot assert registry completion or bypass
  complete validation.
- **Scale:** the registry-only completion receipt is strictly bounded to one
  `RecordRegistry` mutation (~100 bytes), independent of entity population or
  history length.

## Checks

- Public-boundary RED-then-GREEN regression
  `registry_completion_succeeds_when_prefix_head_delta_exceeds_frame_limit`
  (`OBL-0438-1`) proving unpatched failure (`LimitExceeded`) and patched
  success (completed registry, `checkpoint_write_failures` incremented, offline
  scrub passes, bounded-dirty reopen admitted).
- Existing `ADR-0275` and `validated_prefix` tests proving small deltas still
  emit the combined receipt unchanged and non-`LimitExceeded` errors still fail
  closed.
