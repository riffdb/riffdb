---
adr: "0388"
title: Operator Aborted Migration Failure Class
status: proposed
tier: surface
date: 2026-11-21
accepted: null
acceptance: null
requires: [ADR-0352]
amends: []
supersedes: []
requirements: [MIG-024]
packages: [WP-986]
obligations:
  - id: operator-abort-reports-operator-aborted
    package: WP-986
    proof: operator_abort_reports_operator_aborted_and_names_the_retained_backup
    says: After an operator abort over a real daemon, GetContractMigrationOperation reports phase FAILED_CLOSED, online phase ABORTED, failure OPERATOR_ABORTED, and the pre-migration-<operation-id> backup name and manifest hash, and that backup still exists.
  - id: abort-before-backup-names-none
    package: WP-986
    proof: abort_before_the_backup_is_published_reports_operator_aborted_without_a_backup
    says: An operator abort before the pre-migration backup is published reports OPERATOR_ABORTED and no backup.
  - id: cli-shows-operator-aborted
    package: WP-986
    proof: cli_migration_status_reports_operator_aborted_and_the_retained_backup
    says: riffdb migration status of an aborted operation prints failure operator_aborted and the retained backup name.
  - id: stored-aborted-receipt-reads-operator-aborted
    package: WP-986
    proof: an_aborted_online_receipt_written_before_operator_aborted_reads_as_operator_aborted
    says: A golden aborted online receipt in today's format decodes byte-exactly and is reported as OPERATOR_ABORTED with its backup.
  - id: operator-aborted-never-encoded
    package: WP-986
    proof: operator_aborted_is_refused_by_every_durable_failure_encoder
    says: The online receipt, the replicated abort payload, and the stored migration receipt encoders refuse OperatorAborted, so no durable byte changes.
review_triggers:
  - OperatorAborted is reported for any outcome other than an operator abort, or an operator abort reports any other class.
  - OperatorAborted, or any other part of this record, becomes durable bytes, a changelog payload value, or a format version change.
  - An aborted receipt omits a pre-migration backup that the operation published and the abort kept.
  - Migration authority, or any surface that can start, pause, resume, or abort a migration, changes.
---
# ADR-0388: Operator Aborted Migration Failure Class

## Context

An operator `abort` of an online contract migration (`MIG-024`, ADR-0352) ends with online phase `Aborted`, and the stored online receipt (`RDBOMRV1`, format version 1) records no failure class for it; the replicated `OnlineMigrationAbortV1` also carries none. The public receipt is derived on every read by `online_receipt_to_compat_v1` (`crates/riffdb-server/src/maintenance_adapter.rs`), which reports `FailedClosed` and falls back to `InvalidPredecessor` because no other class fits, and omits the backup for every failed or aborted receipt. An operator therefore reads "the predecessor failed validation" for a stop they asked for. `docs/contracts/MIGRATIONS.md` says an abort keeps the `pre-migration-<operation-id>` backup, but the receipt does not name it. SPEC and the accepted records name no class for an abort, and the closed enums `ContractMigrationReceiptFailureV1` and `ContractMigrationFailureClass` have no value for it. The maintainer chose an explicit class in session on 2026-11-21.

`mark_aborted` is reached only from the operator abort control and the worker that honours a pending abort (`RedbOnlineMigrationController::abort`). A promotion that abandons a migration aborts only the replicated `Prepare` row, never an online receipt. v0.2.5 has no online migrations, so no released database holds an aborted online receipt.

## Decision

1. **New class.** `ContractMigrationReceiptFailureV1` gains `OperatorAborted`. `riffdb.v1.ContractMigrationFailureClass` gains `CONTRACT_MIGRATION_FAILURE_CLASS_OPERATOR_ABORTED = 10`, an additive enum value; no field changes number, name, or type. The generated service DTO `ContractMigrationObservationFailure` gains `OperatorAborted`, and the generated gRPC conversion maps it one to one.
2. **Derived, never stored.** `OperatorAborted` exists only in the derived receipt. The stored online receipt, `OnlineMigrationAbortV1`, and the stored migration receipt keep recording no class for an abort. Their encoders refuse `OperatorAborted` as an invalid shape; their decoders, magic, format versions, and tags are unchanged.
3. **Mapping.** `online_receipt_to_compat_v1` maps online phase `Aborted` to a `FailedClosed` transition with `OperatorAborted`, using only transition successors the receipt already allows. `FailedClosed` keeps its stored failure. The `InvalidPredecessor` fallback remains only for a `FailedClosed` online receipt with no stored failure.
4. **Backup named.** An aborted receipt carries the online receipt's `backup_name` and `backup_manifest` when the operation published its `pre-migration-<operation-id>` backup, and neither when it aborted earlier. The stage identity is not reported, because abort deletes the stage. A `FailedClosed` receipt is unchanged.
5. **Receipts already stored.** A stored aborted online receipt written by today's `main`, before this change, holds phase `Aborted` and no failure. It is never rewritten. Because the class is derived on read, it reads after the change as `OperatorAborted` with its backup, the same as a new abort. Stored offline migration receipts, including every receipt written by v0.2.5, never held an operator abort and read unchanged.
6. **Surfaces.** gRPC `GetContractMigrationOperation` and every response carrying `ContractMigrationOperation` report the class in `failure`. The CLI renders the class as `operator_aborted` wherever it renders a contract migration failure class today (`migrate status`, `migration status`, and the operation returned by `migrate abort`). The stable Rust operator client facade returns the proto messages, so it carries the new value. MCP and the generated TypeScript, Python, Go, and Rust application clients expose no migration operation (`docs/contracts/MIGRATIONS.md`) and are unchanged. `docs/contracts/MIGRATIONS.md` names the class and the backup in its abort paragraph and lists the class among the closed failure classes.
7. **Compatibility.** Nothing durable changes, so a database opens on the new and the previous binary alike, and the offline data-preserving path is the existing database itself. A client built before this change receives the unrecognised enum value 10 for an aborted operation. That break is allowed before 1.0.0 and is stated in the release notes.
8. **SPEC.** The acceptance commit replaces the `MIG-024` paragraph of `SPEC.md` with the text below, and records the change in the SPEC version table:

   > `MIG-024` The CLI and operator service MUST default `migrate up` to online mode
   > with live progress observation, provide `migrate status | pause | resume | abort`
   > and explicit `--offline`, and unify `push --migrate` and `application deploy` so
   > one invocation completes online contract cutover and deploys updated
   > `QueryModule`s, `ReactiveModule`s, and role bindings. An operator `abort` MUST
   > end the operation `FailedClosed` with failure class `OperatorAborted`, which no
   > other outcome reports, and its receipt MUST name the retained
   > `pre-migration-<operation-id>` backup when the operation published one.

## Standing design tests

- **Interface safety (AGENTS.md boundary 11):** the class is output only; no request field accepts it and no caller can set it. Who may abort, the `MigrateContract` authority, and the abort's effects (stop the worker, release the hold, delete the stage, keep the backup) are unchanged. The surface becomes more accurate: an abort is no longer reported as a predecessor validation failure. The backup name is an existing redacted identity the receipt already carries for other phases; no path, row value, or credential is added.
- **Scale:** one more arm in a per-read mapping, plus a backup name already held in the receipt. No scan, no new state, no new durable row.

## Checks

- `crates/riffdb-cli/tests/online_migration_workflow.rs` or `tests/storage_recovery/online_migration_cutover_matrix.rs`: the real-daemon abort proofs. The tightened `abort_that_outlives_the_worker_stop_wait_keeps_the_claim_until_the_receipt_is_terminal` changes its pinned `InvalidPredecessor` to `OperatorAborted`.
- A new golden fixture of an aborted online receipt in today's `RDBOMRV1` format under `fixtures/storage/`, with its decode-and-report test.
- `crates/riffdb-storage-api/tests/`: the encoder refusals.
- Regenerated `proto` artifacts and fixtures: `crates/riffdb-proto/src/generated/`, `fixtures/proto/` and `crates/riffdb-proto/fixtures/` (`schema-inventory.txt`, `public-schema-hashes.txt`, `public-client-vectors.txt`, `public-validation-v1.rs.in`), and `fixtures/compatibility/operation-adapters-v1/` through `./scripts/generate-operation-adapters`; `./scripts/check-generated` and `crates/riffdb-proto/tests/public_client_vectors.rs` pass.
- `./scripts/handbook check`, `./scripts/check-adr-obligations`.
