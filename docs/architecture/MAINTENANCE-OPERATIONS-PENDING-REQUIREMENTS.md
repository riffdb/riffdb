# Maintenance operations pending requirements

Annex to proposed ADR-0388. The text of a record's section of this page at
the revision the maintainer accepts is part of that record. Until then the
identifiers below are pending: they are not in `SPEC.md`, in the record's
`requirements` or in any package's `requirements`. The record keeps no
deferred obligation whose proof does not exist, because those proofs are
built by its packages; each is instead a requirement owned by the package
that builds it, and that package cannot close without a `req:` tag on a
public-boundary test (`tests/**`, `crates/*/tests/**`) or a script wired into
`./scripts/ci-all` (`docs/CONTRIBUTING.md`, "Obligations and requirement
tags"). Each entry names, after its owner, the test the record planned as its
proof; the name is guidance for the package, not part of the requirement.

Families: `OAB` (operator-aborted migration failure class, ADR-0388). The
prefix occurs nowhere in `SPEC.md`.

## Acceptance-commit mechanics

Each record is accepted in its own commit, which touches only `adr/**`,
`work_packages.yaml` and `SPEC.md`, adds only its own family, and does all of
the following together:

1. Sets the record's `status: accepted`, `accepted:` and `acceptance:`, adds
   its identifiers to its `requirements`, and regenerates the index.
2. Adds the record's subsection, named below, at the end of SPEC section 4.8,
   after any subsection an earlier acceptance appended there, holding the
   record's requirements and taking only the text after the colon (the
   parenthesised owner and planned proof are not copied), and the record's
   row after the `MIG-*` row of Appendix E, without which
   `check-requirement-coverage` treats the identifiers as unknown.
3. Applies the SPEC amendments the record states, verbatim.
4. Adds each identifier to its owning package's `requirements`.

`./scripts/check-adr-obligations` then passes because every obligation the
record still declares has an existing proof, and
`./scripts/check-requirement-coverage` passes because every new identifier is
claimed by an open package. A later commit marks a record's section
superseded by `SPEC.md`.

## ADR-0388 (`OAB`)

Subsection `### Operator-aborted migration failure class (ADR-0388)`; Appendix
E row `` | `OAB-*` | Operator-aborted contract migration failure class and retained backup | ``.
SPEC amendment: decision 8's replacement of the `MIG-024` paragraph. The
record declares no obligation. All five requirements are owned by WP-986.

- `OAB-001` (WP-986; `operator_abort_reports_operator_aborted_and_names_the_retained_backup`):
  After an operator abort over a real daemon, `GetContractMigrationOperation`
  MUST report phase `FAILED_CLOSED`, online phase `ABORTED`, failure
  `OPERATOR_ABORTED`, and the `pre-migration-<operation-id>` backup name and
  manifest hash, and that backup MUST still exist.
- `OAB-002` (WP-986; `abort_before_the_backup_is_published_reports_operator_aborted_without_a_backup`):
  An operator abort before the pre-migration backup is published MUST report
  `OPERATOR_ABORTED` and no backup.
- `OAB-003` (WP-986; `cli_migration_status_reports_operator_aborted_and_the_retained_backup`):
  `riffdb migration status` of an aborted operation MUST print failure
  `operator_aborted` and the retained backup name.
- `OAB-004` (WP-986; `an_aborted_online_receipt_written_before_operator_aborted_reads_as_operator_aborted`):
  A golden aborted online receipt in the `RDBOMRV1` format written before
  `OperatorAborted` existed MUST decode byte-exactly and be reported as
  `OPERATOR_ABORTED` with its backup.
- `OAB-005` (WP-986; `operator_aborted_is_refused_by_every_durable_failure_encoder`):
  The online receipt, the replicated abort payload, and the stored migration
  receipt encoders MUST refuse `OperatorAborted`, so no durable byte changes.
