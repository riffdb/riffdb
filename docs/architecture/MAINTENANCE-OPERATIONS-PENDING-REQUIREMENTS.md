# Maintenance operations pending requirements

Annex to ADR-0388 and ADR-0389, both accepted on 2026-11-22. The text of a record's section of
this page at the revision the maintainer accepts is part of that record. Until then the
identifiers below are pending: they are not in `SPEC.md`, in the record's
`requirements` or in any package's `requirements`. The record keeps no
deferred obligation whose proof does not exist, because those proofs are
built by its packages; each is instead a requirement owned by the package
that builds it, and that package cannot close without a `req:` tag on a
public-boundary test (`tests/**`, `crates/*/tests/**`) or a script wired into
`./scripts/ci-all` (`docs/CONTRIBUTING.md`, "Obligations and requirement
tags"). Each entry names, after its owner, the test the record planned as its
proof; the name is guidance for the package, not part of the requirement.

Families: `OAB` (operator-aborted migration failure class, ADR-0388), `MSC`
(maintenance status reads and custody, ADR-0389). Neither prefix occurs in
`SPEC.md`. The two records are independent and may be accepted in either
order; both touch only the end of section 4.8, and ADR-0388's `MIG-024`
replacement is the only amendment of existing SPEC text.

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

> **Superseded by `SPEC.md` (section 4.8).** ADR-0388 was accepted and
> `OAB-001` to `OAB-005` are in SPEC section 4.8, "Operator-aborted migration
> failure class (ADR-0388)". WP-986 implements them. This section remains the
> record's annex as accepted.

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

## ADR-0389 (`MSC`)

Subsection `### Lock-free maintenance status reads and maintenance custody (ADR-0389)`;
Appendix E row `` | `MSC-*` | Lock-free maintenance status reads, narrowed maintenance custody and the busy response | ``.
No SPEC amendment. The record keeps the two obligations whose proofs exist:
`pending-control-busy`
(`abort_that_outlives_the_worker_stop_wait_keeps_the_claim_until_the_receipt_is_terminal`)
and `follower-runs-no-maintenance`
(`a_follower_refuses_every_maintenance_start_as_follower_mode_until_promoted`),
the public-boundary half of the former `promotion-behind-custody`, whose
explored-schedule half is `MSC-009`. `MSC-009`'s tag sits on the
explored-schedule test over `MaintenanceCustody` wherever that type's
schedules can be explored; its public-boundary counterpart is
`follower-runs-no-maintenance`, as the record's boundary proof was before.

- `MSC-001` (WP-988; `maintenance_status_reads_answer_during_an_online_backup`):
  While a real daemon's online backup is held at a test barrier inside its
  artifact build, `GetOfflineMaintenanceOperation` for that backup MUST return
  its current durable phase, and `GetContractMigrationOperation` for an
  earlier migration MUST return `Found`; neither MAY return
  `StorageUnavailable`.
- `MSC-002` (WP-988; `migration_status_reads_answer_during_the_promotion_cutover`):
  While a real daemon's promotion is held at a test barrier inside its
  cutover, after it takes maintenance custody and the slot and before startup
  reconciliation returns, `GetContractMigrationOperation` on that node MUST
  return the retryable `StorageUnavailable` without waiting for custody, the
  slot or the receipt lock; after the promotion installs the promoted route,
  the same call MUST return `Found` for a migration completed before the
  promotion (ADR-0389 Amendment 1).
- `MSC-003` (WP-988; `maintenance_status_reads_answer_while_the_slot_is_held_and_awaited`):
  With the maintenance slot write lock held and a second writer waiting for
  it, `GetOfflineMaintenanceOperation`, `GetContractMigrationOperation` and
  the installation migration receipt reader MUST all complete without
  waiting for either writer.
- `MSC-004` (WP-988; `migration_status_reads_never_go_backward_across_phase_transitions`):
  Status reads polled while an online migration's receipt changes phase MUST
  each return a whole published receipt, and no read MAY report an earlier
  phase than a read that completed before it started.
- `MSC-005` (WP-988; `offline_maintenance_observation_reports_the_published_receipt_not_a_cache`):
  A `GetOfflineMaintenanceOperation` issued after a receipt transition is
  published MUST report the new phase even while the maintenance slot is
  held, and no observation cache MAY remain on `MaintenanceController`.
- `MSC-006` (WP-989; `abort_during_an_online_backup_is_honoured_or_refused_busy_never_unavailable`):
  While a real daemon's online backup is held inside its artifact build,
  Pause, Resume and Abort of an earlier migration MUST return what they return
  for its terminal state, and Abort of an unknown operation MUST return
  `not_found`; none MAY return `StorageUnavailable`.
- `MSC-007` (WP-989; `a_second_maintenance_start_during_an_online_backup_is_refused_busy_naming_the_backup`):
  While an online backup is held inside its artifact build,
  `CreateOfflineBackup`, `StartOfflineStorageScrub` and
  `ApplyContractMigration` under new operation IDs MUST each return
  disposition `BUSY`, naming holder `ONLINE_BACKUP` and the backup's
  operation ID, and a repeat of the backup's own start MUST return
  `ALREADY_ACCEPTED`.
- `MSC-008` (WP-989; `demotion_waits_for_an_online_backup_artifact_and_never_interleaves`):
  On a real primary whose online backup is held inside its artifact build, a
  switchover's demotion MUST NOT be applied until the backup's receipt is
  terminal; the published backup manifest MUST name the pre-demotion lineage
  and frontier, and the demotion MUST then complete.
- `MSC-009` (WP-989; `promotion_cutover_waits_for_custody_held_by_an_online_backup`):
  Under every explored schedule of a backup holding custody against a
  promotion acquiring it, the promotion's cutover MUST begin only after the
  backup releases custody, and no slot write MAY be held across the backup's
  artifact phase.
