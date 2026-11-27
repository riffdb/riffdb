# Catalog V3 pending requirements

Annex to ADR-0384, ADR-0379 and ADR-0381. The identifiers below are pending:
they are not in `SPEC.md`, in any record's `requirements` or in any package's
`requirements` while the records are proposed. The records keep no deferred
obligation, because none of their proofs exists before building; each proof
is instead a requirement owned by the package that builds it, and that package
cannot close without a `req:` tag on its proof (`docs/CONTRIBUTING.md`,
"Obligations and requirement tags"; `scripts/check-requirement-coverage`
rule 3).

Families: `CVT` (catalog V3 and the 0.3.0 conversion, ADR-0384), `PRT`
(promotion retirement, ADR-0379), `SGC` (saga compensation, ADR-0381). None of
the three prefixes occurs in `SPEC.md`; outside this page they appear only in
prose that cites these pending identifiers (ADR-0385,
`docs/performance/multi-node-endurance.md`, `work_packages.yaml`).
`WF-015` (ADR-0381 decision 14) is owned by WP-954.

Historical: the records are accepted and SPEC holds the live identifiers.
Accepted ADR-0399 withdrew CVT-006 to CVT-011, PRT-006 to PRT-008, SGC-012
and END-022 with the storage conversion (WP-998); the conversion text below
records what was planned, not a supported upgrade.

This page is the source only until acceptance. The acceptance commits may
touch only `adr/**`, `work_packages.yaml` and `SPEC.md`, so a later commit
marks this page superseded by SPEC once the last of the three is accepted.

## Acceptance-commit mechanics

The records are accepted before any of their packages builds, one acceptance
commit per record, in this order: ADR-0384; ADR-0379, which requires it;
ADR-0377 and ADR-0378 in number order; ADR-0381, which requires ADR-0378 and
amends ADR-0377. ADR-0384 and ADR-0379 need not wait for the other three. Each
commit, which touches only `adr/**`, `work_packages.yaml` and `SPEC.md`, adds
only its own family and does all of the following together:

1. Adds the record's identifiers to `SPEC.md` with the wording below as it
   stands at the accepted revision, taking only the text after the colon; the
   parenthesised owner is never copied into SPEC (`check-named-artifacts`
   would read a named script there as missing): `CVT-*` after `AFC-014` in section 24.5.8,
   `PRT-*` at the end of section 13.5, and `SGC-*` with `WF-015` (ADR-0381
   decision 14) after `WF-014` in section 24.5.5. In the same commit it applies
   the SPEC amendments the record states, verbatim: ADR-0384 decision 21
   (AFC-003, AFC-005, AFC-006, AFC-009, AFC-013, AFC-014, REP-010, VER-008
   and three 13.5 passages) and ADR-0379 decision 14 (the 13.5 paragraph).
2. Adds the identifiers to the record's `requirements`.
3. Adds each identifier to the `requirements` of its owning package.
4. Registers the record's family in SPEC Appendix E (`CVT-*`, `PRT-*` or
   `SGC-*`), without which `check-requirement-coverage` treats the
   identifiers as unknown.
5. Bumps the SPEC version, adds its version-history row, and sets
   `work_packages.yaml` `spec_version` to match.

`./scripts/check-adr-obligations` then passes because the record declares no
obligation, and `./scripts/check-requirement-coverage` passes because every new
identifier is claimed by an open package. Both were confirmed on 2026-11-21 on a
discarded scratch worktree in which the three records were accepted in order
in separate commits, with ADR-0384 decision 21's text applied:
`check-adr-obligations`, `check-requirement-coverage`, `check-named-artifacts`,
`check-adr-form` and `adr-index --check` passed after each.

Proof placement: every tag sits on a test under `tests/**` or
`crates/*/tests/**`, or on a script that `scripts/ci-all` runs, never on a
test inside crate sources. `check-requirement-coverage` accepts a tag in any
file holding a test, so this placement is checked by the reviewer. Tests of catalog-V3-only behaviour run in the V3
leg until WP-970 (ADR-0384 decision 6).

## ADR-0384 (`CVT`)

- `CVT-001` (WP-965): A store created by the Fresh V3 recipe MUST bootstrap its
  first capability, deploy a contract, commit, serve composite views and
  consumers, export, scrub with authority withdrawal, back up and reopen under
  both commit profiles, and two concurrent initialisations MUST leave one
  winner.
- `CVT-002` (WP-965): Until the switch the V3 leg MUST run every target with
  binaries built under the leg configuration, each reporting it, MUST fail if
  any created store is catalog V2, and its pending list MUST only shrink
  against its frozen baseline.
- `CVT-003` (WP-966): A catalog V3 primary and follower MUST register,
  bootstrap, stream, restart, fence, demote and re-attach with real daemons.
- `CVT-004` (WP-967): A catalog V3 store MUST back up, restore into a new
  incarnation with its inheritance fact, reopen, archive and recover to a
  point in time, and a process cut at each restore edge MUST leave the
  predecessor or the successor.
- `CVT-005` (WP-968): A catalog V3 follower MUST promote with its inheritance
  fact and retirement record, restart as a full primary, complete an online
  contract migration and seed a new follower.
- `CVT-006` (WP-969): The conversion MUST decide the marker inventory before
  any engine open, refusing an unknown one, including an epoch-2 writer-3
  store, with no file touched; MAY then repair the engine of a store it holds;
  and MUST refuse, before any change to markers or logical content (the rows
  of the last durable engine commit) and with a typed reason and remedy, a
  running daemon, a fenced store, an attached follower, a registration that is not Retired, a
  legacy hold, an unshipped archive tail, a projection or derived-provider
  checkpoint behind the tail, an online contract migration in
  flight, an open maintenance receipt, an unresolved fence, an epoch-2
  writer-3 store, and a promotion with a contradictory receipt or an absent
  one without the explicit acceptance.
- `CVT-007` (WP-969): Preparation MUST hydrate every stub, verify none remains,
  and remove the journal files and locator snapshot in the fixed order; every
  resolved commit and history row MUST stay byte-identical; at each process
  cut the store MUST be opened and served by the pinned binary that wrote it,
  the other pinned binary MUST refuse it or offer only its own upgrade, and a
  rerun MUST complete it.
- `CVT-008` (WP-976): A dry run MUST hold the original's exclusive
  maintenance owner from before the marker decision until the copy is
  deleted, MUST never open the original's engine, MUST read the original's
  maintenance store read-only and write nothing to the backup root, MUST
  refuse with the exact byte count of its measured estimate and margin when
  scratch space is short, also when the filesystem runs short during the run,
  and MUST run the full conversion on a copy outside the data directory; on a
  cleanly stopped and on a crashed v0.2.5 Standard fixture its outcome,
  predicted cut receipt, retirement record, counts and final size MUST equal
  the real run's on the same fixture, the original's markers and logical
  content MUST be unchanged, and the copy MUST be gone afterwards.
- `CVT-009` (WP-976): The conversion of a v0.2.5 store and of an epoch-2
  catalog V2 store, pruned or not, promoted or not, each fixture holding outbox
  rows, consumer checkpoints, at least one idempotency record and a retired
  follower registration, MUST keep byte-identical every resolved entity,
  commit, event, outcome, idempotency record, audit fact, capability, consumer
  checkpoint and outbox row and the application frontier; within those kept
  classes the only differences MUST be the added `V2ToV3`, retirement and
  completion facts, the removed validated Retired registrations and the
  converted saga rows, while history below the cut anchor is deleted and the
  catalog, admission, registry and source tables change as the cut defines;
  the host's final validation MUST pass.
- `CVT-010` (WP-976): A process cut at every edge from the first marker write
  to the post-cut retirement MUST leave a store that both pinned earlier
  binaries refuse at format preflight without offering an upgrade; a rerun
  MUST accept each intermediate inventory and complete without a second
  allocation; a failure or rerun refusal before the cut MUST restore the saved
  original markers in reverse order; the saved file MUST be written
  atomically and be gone after the cut and before the completion fact.
- `CVT-011` (WP-977): After conversion no history row below the cut anchor, no
  stub, no journal file and no epoch-promise file in the maintenance store MAY
  remain, and the promise MUST survive any refusal or failure before the cut; a process cut during deletion or before
  the completion fact MUST be refused by both pinned earlier binaries and
  completed by a rerun; the completion fact MUST be written last.
- `CVT-012` (WP-970): The release daemon MUST refuse every marker inventory
  other than the final pair or no store (which Fresh V3 creation initialises)
  before any engine open, an unknown one such as an epoch-2 writer-3 store
  with the unknown-format refusal, MUST open the final pair
  with its ordinary repairing open and decide on the in-store facts before any
  marker advance, MUST start after a crash of a running store, MUST open only a
  catalog V3 store whose origin is `FreshV3`, or `V2ToV3` with the completion
  fact, and MUST refuse with markers and logical content unchanged an epoch-1
  store, a catalog V2 store at any writer, an incompletely converted store
  naming the rerun, a V2 backup and a V2 archive prefix; a converted store
  MUST start and commit, and after follower bootstrap the cluster MUST serve.
- `CVT-013` (WP-970): Every store and backup of this release MUST carry the v1
  fence marker, and the pinned v0.2.5 and previous main binaries MUST refuse a
  converted store, a Fresh V3 store and a backup of either with a typed format
  refusal, never an offered upgrade.
- `CVT-014` (WP-970): After the switch the V3 leg check MUST prove that the
  default leg creates only catalog V3 stores.

## ADR-0379 (`PRT`)

- `PRT-001` (WP-952): The retirement record and attribution MUST have frozen
  vectors; start-up inspection and lifecycle reciprocity MUST accept exactly
  one retirement under a promotion's request identity, after its Succeeded
  audit and matching its control row, and a retirement naming another
  lineage, control sequence or digest, preceding its control row, or second
  for one promotion MUST be corruption at source open and in scrub; on a store
  converted from catalog V2 the lineages compare as ADR-0384 decision 12
  states.
- `PRT-002` (WP-968): A catalog V3 promotion MUST NOT report completion or
  readiness before its retirement is durable, written only after the matching
  receipt is durably Succeeded and complete validation passed in the same
  owner, and a process cut before the receipt, between it and the retirement,
  and after the retirement MUST converge to one retired, ready primary.
- `PRT-003` (WP-968): After a catalog V3 promotion an online contract
  migration MUST complete on the promoted node live and after restart, and a
  same-operation re-apply MUST complete on primary and follower.
- `PRT-004` (WP-968): A retired store MUST restart and run a maintenance
  operation with its ledger intact and with it lost, MUST stay fenced on a
  contradictory receipt, and a follower MUST hold the retirement as history
  while a later promotion stays unretired until it writes its own.
- `PRT-005` (WP-968): A retired store whose receipt is absent MUST stay ready
  and report the standing promotion-receipt finding until the receipt is
  restored or the loss acknowledged.
- `PRT-006` (WP-976): An unretired earlier-release promotion MUST be reconciled
  before the cut and retired after it with `receipt_evidence = Joined`, a
  rerun after a cut between them MUST complete it, and no row MAY be lost.
- `PRT-007` (WP-976): With the ledger lost, the conversion MUST refuse an
  unretired promotion unless the operator passes the explicit acceptance, MUST
  then retire it as `AbsentAccepted` keeping every row, and MUST never
  override a present receipt.
- `PRT-008` (WP-956): The conversion host MUST refuse a running or foreign
  store, resolve configuration and validation inputs as the daemon does, run
  a registered test-fixtures conversion idempotently across a process cut in
  each phase, decide refusals before any change leaving the store
  byte-identical, and change its fixture marker only after preparation and
  before the first commit.
- `PRT-009` (WP-970): An earlier binary MUST refuse a catalog V3 store, backup
  or frame carrying a retirement with a typed format refusal, and the frozen
  retirement vectors MUST decode byte-identically.

## ADR-0381 (`SGC`)

All on catalog V3 stores.

- `SGC-001` (WP-954): A saga whose starting capability is revoked after an
  effectful step MUST compensate under the capability pinned on that step,
  reach Compensated, and let retire-before succeed.
- `SGC-002` (WP-954): Compensation MUST complete when the pinned capability has
  expired, with row policy evaluated on that capability's recorded principal
  facts.
- `SGC-003` (WP-954): After revocation no forward step MAY commit, and a pinned
  capability MUST never authorise a forward step.
- `SGC-004` (WP-954): A pin MUST authorise only the declared compensation of its
  own committed effectful step with the derived input.
- `SGC-005` (WP-954): A compensation authority that does not match the stored
  saga row and its pinned capability MUST be refused before and after
  evaluation.
- `SGC-006` (WP-954): A capability record MUST be insert-once, and no operation
  MAY delete it or change its grant, audiences, issue or expiry times or
  row-policy principal.
- `SGC-007` (WP-954): An unscoped orchestrator MUST resume a compensating saga
  without any authority comparison or rebinding, and cancel MUST never rebind
  authority.
- `SGC-008` (WP-954): A compensation denied under its pin MUST park as
  CompensationFailed and retry the same identity on resume, and cancel after
  an effectful step without a handler MUST park with reason NoHandler.
- `SGC-009` (WP-954): Abandon MUST end a CompensationFailed saga from each
  reason as AbortedUncompensated recording operator, reason and uncompensated
  steps, and MUST be refused for any other caller or for a saga that can still
  compensate.
- `SGC-010` (WP-954): A process cut at each point of a pinned compensation and
  of an abandon MUST converge to one compensating commit per step and one
  terminal row.
- `SGC-011` (WP-954): The V2 saga encoding MUST round-trip its golden fixture,
  and a V1 saga row or frame, or a `.sagalog` file, on a catalog V3 store MUST
  be a typed format error naming the conversion.
- `SGC-012` (WP-976): The conversion MUST carry every saga held in rows, in the
  `.sagalog` and in journal saga frames, pin each committed effectful step or
  list it as underivable, write a revoked-capability saga so that it
  compensates, and delete the `.sagalog` after the saga rows commit.
