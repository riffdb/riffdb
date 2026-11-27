---
adr: "0400"
title: Withdraw The Upgrade Obligations ADR-0399 Left Standing
status: accepted
tier: guarantee
date: 2026-11-26
accepted: 2026-11-27
acceptance: 'maintainer, in session, 2026-11-27: exact text accepted as it stands at dfbcd7c55'
requires: [ADR-0399]
amends:
  - ADR-0039 by withdrawing OBL-0039-3 (the startup-only migration port and its session binding), whose subject, the open-time V1-to-V2 index migration, no longer exists.
  - ADR-0276 by withdrawing OBL-0276-1 (the backup-bound offline upgrade of exact predecessor markers).
  - ADR-0277 by withdrawing OBL-0277-1 (the offline upgrade's free-space floor).
  - ADR-0278 by withdrawing OBL-0278-3 (the backup-bound writer-3 to writer-4 upgrade).
supersedes: []
requirements: []
packages: [WP-998]
struck_obligations:
  d6baeb5d8815ae8f2ec6fc4d70d7fb1d0994673c1354f39f819abb8ce542736b: Context sentence citing ADR-0376 f68, which ADR-0376 owns and WP-998 proves; not an obligation of this record.
obligations: []
review_triggers:
  - A withdrawn obligation's subject (open-time index migration or an offline writer upgrade) is reintroduced before 1.0.0.
---
# ADR-0400: Withdraw The Upgrade Obligations ADR-0399 Left Standing

## Context

ADR-0399 (accepted 2026-11-26) removes every upgrade path before 1.0.0 and
assigns the deletion to WP-998. Its decision 12 removed ADR-0377's upgrade
obligations, but four obligations of other accepted records, all about
upgrade or migration machinery, were not named. WP-998 deleted that
machinery and their proof tests as briefed, so
`./scripts/check-adr-obligations` now fails on them. Only the maintainer can
change accepted text, so the package stopped and reported.

The four are: OBL-0039-3 (the startup migration port for V1-to-V2 index
rows), and OBL-0276-1, OBL-0277-1 and OBL-0278-3 (the offline writer
upgrade, its free-space floor and the writer-3 to writer-4 upgrade). Two
others whose proofs WP-998 deleted are not among them, because their
subject is still live: ADR-0376's `f68-release-source-upgrade-rollback`
(`cargo riffdb upgrade` still swaps binaries and must roll them back,
ADR-0399 decision 4, AFC-014) and ADR-0275's OBL-0275-1 (after online
pruning removes the validated-prefix checkpoint, a completed registry
binding still permits bounded startup without a population walk, which
holds on Fresh V3 stores). WP-998 restores both proofs on current stores.

## Decision

1. **Withdrawn.** The four obligations above are withdrawn, never reused.
   Each one's subject is a path ADR-0399 decisions 1, 2, 6 and 7 forbid
   before 1.0.0: open-time migration or an offline writer upgrade.
2. **The rest of each record stands.** ADR-0039's other obligations and
   ADR-0039's V2 index row format and its validation stand, because served
   stores hold V2 index rows. ADR-0275 whole, ADR-0278 OBL-0278-1 and
   OBL-0278-2, and the bounded startup and journaled reclamation they prove,
   stand.
3. **What replaces them.** A store holding a V1 index row, or any marker
   other than the binary's, is refused as ADR-0399 decisions 2 and 3
   require. WP-998's boundary tests
   `a_v1_index_row_is_refused_on_every_open_without_mutation` and
   `real_riffdbd_refuses_a_v1_index_row_before_public_readiness`, and
   ADR-0399's obligation test, prove it.
4. **Acceptance mechanics.** The acceptance commit removes OBL-0276-1,
   OBL-0277-1 and OBL-0278-3 from their records' front matter,
   and moves OBL-0039-3 to ADR-0039's struck obligations with the reason
   "Withdrawn by ADR-0400: open-time index migration removed by ADR-0399",
   as ADR-0399 decision 12 did for ADR-0377.

## Options considered

1. **Keep the machinery so the proofs stay green:** contradicts ADR-0399
   decision 1. Rejected.
2. **Strike the obligations without a record:** changes accepted text
   without acceptance. Rejected.
3. **Withdraw them by this record:** chosen.

## Consequences

- `./scripts/check-adr-obligations` passes after WP-998 merges.
- No code, durable format, public surface or requirement changes. WP-998
  already deleted the machinery under ADR-0399.

## Standing design tests

- **Interface safety:** unchanged; no surface migrates or upgrades a store.
- **Scale:** unchanged.

## Checks

- `./scripts/check-adr-form`, `./scripts/check-adr-obligations` (on WP-998's
  branch after acceptance).
