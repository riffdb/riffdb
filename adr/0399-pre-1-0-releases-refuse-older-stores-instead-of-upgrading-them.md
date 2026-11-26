---
adr: "0399"
title: Pre-1.0 Releases Refuse Older Stores Instead of Upgrading Them
status: accepted
tier: guarantee
date: 2026-11-26
accepted: 2026-11-26
acceptance: 'maintainer, in session, 2026-11-26: exact text accepted as it stands at 81c7aee13'
requires: [ADR-0353, ADR-0384, ADR-0398]
amends:
  - ADR-0384 by removing decisions 7 to 12, 14, 16, 17 and 18 (the conversion host, eligibility, dry run, run order, cut, retirement and deletion, what the conversion keeps, pruned stores, fenced primaries and the upgrade procedure); decision 1's clause keeping catalog V1 and V2 decodable for the host; decision 13's completion fact, intermediate inventories and rerun, keeping its marker pair and open rule as decision 2 here; decision 15 down to the typed refusal of an earlier backup or archive; decision 19(b), which WP-998 completes in 0.3.0; decision 20's CVT-006 to CVT-011 and the conversion owners; decision 21's text, replaced by decision 10 here; and the context's 2026-11-21 upgrade rule. Decisions 2 to 6 and 19(a) stand.
  - ADR-0353 decision 1's third bullet (OnlineCompatibleAdvance), replaced by decision 2; decision 2 whole (upgrade-check, `riffdb storage upgrade --online`); decision 3's in-place binary upgrade of the former primary. Decision 1's marker, decision 3's switchover and decision 4 stand.
  - ADR-0398 decision 2's minimum-reader sentence, decision 3's conversion minting and its keep-list entries "compatible format advance, online format upgrade", decision 5's rows for a store without an identity and its v1 rewrite, decision 6 whole, and the consequence that a store lacks an identity until its first start.
  - ADR-0379 decision 4's second writer, decision 12 from its sentence on `riffdb storage upgrade` to its end, decision 13 whole, decision 14's paragraph and decision 15's WP-956 and WP-976 owners.
  - ADR-0381 decision 2's conversion writer of `Underivable`, decision 11's conversion input and remedy, decisions 12 and 13 whole.
  - ADR-0326 decisions 1, 4 to 9, 17 and 19 and ADR-0325 decisions 11 to 13, as ADR-0384 amended them; the V2-to-V3 cut has no path.
  - ADR-0380 decision 19's format 1 receipt handling, offline abort and offline upgrade test; its handshake refusal stands.
  - ADR-0385 decisions 2, 5, 8, 14, 15 and 19 and ADR-0386 decision 2's pre-measurement row, by replacing the upgrade pre-phase with a history phase on the candidate.
  - ADR-0387 decision 14, by replacing the migration with cluster formation on new stores.
  - ADR-0359 decisions 1 and 4, ADR-0377 decision 13's online format upgrade clauses and its six upgrade obligations, and ADR-0376 decision 6's online format upgrade sentence.
supersedes: [ADR-0367, ADR-0396]
requirements: [AFC-005, AFC-006, AFC-009, AFC-013, AFC-014, CVT-006, CVT-007, CVT-008, CVT-009, CVT-010, CVT-011, CVT-012, CVT-013, PRT-001, PRT-006, PRT-007, PRT-008, PRT-009, SGC-011, SGC-012, CQA-016, END-013, END-016, END-017, END-022, VER-006, VER-008]
packages: [WP-970, WP-977, WP-978, WP-979, WP-998, WP-960, WP-971, WP-972, WP-975, WP-997]
obligations:
  - id: earlier-release-store-is-refused-unchanged
    description: A store written by an earlier release or build (v0.2.5's epoch-1 marker, a main build's epoch-2 writer-1 or writer-2 marker, or the release marker pair over a store whose origin is not FreshV3) is refused at daemon startup with RDB-FORMAT-0101 unsupported_format, and every file in its data directory and backup root is unchanged.
    package: WP-970
    proof: a_store_written_by_an_earlier_release_is_refused_at_startup_and_changes_nothing
review_triggers:
  - Any path opens, reads, converts, imports or advances a store, backup or archive whose marker differs from the binary's, or a catalog V3 store whose origin is not FreshV3.
  - A format refusal creates, changes, moves or deletes any file in the data directory or backup root.
  - A flag, setting, environment variable or command forces, ignores, resets or converts past the refusal.
  - Before 1.0.0, a pinned earlier binary, an allow-list of earlier registries, or a conversion, import, dual-format reader or mixed-version path is added.
  - A frozen vector or registered identity of an earlier format is deleted or reused.
---
# ADR-0399: Pre-1.0 Releases Refuse Older Stores Instead of Upgrading Them

## Context

On 2026-11-21 the maintainer ruled that before 1.0.0 a breaking format change
needs no online or mixed-version machinery but keeps an offline
data-preserving upgrade for every existing store. ADR-0384 decisions 7 to 18
built that as `riffdbd --convert-storage`. On main today: the host (WP-956),
intake, refusals and dry run (WP-969, ADR-0396) and markers, cut, saga
conversion and post-cut retirement (WP-976). WP-977's deletion and completion
fact are built but not merged. CI builds two pinned earlier binaries
(`fixtures/compatibility/previous-binaries-v1.json`: v0.2.5 at `9aff4ad80`,
previous main at `32c0847bb`) with `scripts/build-previous-binaries`, and the
host admits main's registries from `main-record-registries-v1.txt`.

Three more upgrade paths exist: `OnlineCompatibleAdvance` advances a marker
at open (ADR-0353 decision 1); `riffdb storage upgrade --online` stages a
successor and swaps it in (ADR-0353 decision 2, ADR-0359, ADR-0367, ADR-0377
decision 13; `online_format_upgrade.rs`, 4,599 lines plus 3,966 test lines);
`riffdb storage upgrade` advances the writer offline (`format_upgrade.rs`).
The WP-997 builder found that the online swap carries one store's instance
identity into another, against ADR-0398.

On 2026-11-26 the maintainer ruled that, with no production users, RiffDB
provides no upgrade path before 1.0.0: a new binary refuses an older store
with a typed "unsupported format, create a new database" error, and no
conversion, export/import upgrade, pinned-binary test, dual-format reader,
mixed-version handling or in-place upgrade exists. The marker check,
versioned encodings with current fixtures, and a release-note line stay. A
PostgreSQL server likewise refuses a data directory of another major version
and names the remedy; its upgrade tools are separate, and RiffDB ships none.

## Decision

1. **No upgrade path before 1.0.0.** No release before 1.0.0 opens, reads,
   converts, imports or advances a store, backup or archive written by a
   release or build with another durable format. This replaces the
   2026-11-21 rule. Application export stays a supported way to take data
   out (AGENTS.md boundary 12), but no release imports an export as an
   upgrade.
2. **Open only the binary's own format.** Format preflight runs under the
   exclusive owner before any engine open (AFC-002):
   - no store: Fresh V3 creation (ADR-0384 decision 2);
   - a marker pair equal to the binary's in every field (the v2 marker's
     four fields and the v1 fence): ordinary repairing open, then the
     store is served only if its catalog is V3 and its origin is `FreshV3`;
   - anything else: refused (decision 3).

   No marker is advanced at open; `OnlineCompatibleAdvance` is removed. A
   release that changes no durable encoding keeps its identity, so patch
   releases and same-format rolling restarts open stores as today. A change
   that ADR-0353 decision 1 would have met by raising the writer or the
   minimum reader instead changes the identity and refuses every earlier
   store. Corrupt, ambiguous or undecodable markers keep their AFC-003
   refusals.
3. **The refusal.** Daemon and follower start, restore, archive replay and
   extension, and offline maintenance refuse an earlier format before any
   engine open; a matching marker over a wrong catalog or origin is refused
   after the read-only decision, markers and logical content unchanged.
   Restore refuses before replacing the target (AFC-007). The code is the
   existing `RDB-FORMAT-0101`, reason `unsupported_format`, action
   `create_new_database`, carrying the retained and binary identities and
   no path or stored value. The process exits non-zero; nothing is created,
   repaired, moved or deleted, and no option forces, resets or converts.
   The handshake refusals of REP-010 and CQA-016 are unchanged.
4. **Handbook remedy.** `docs/upgrade-removal.md` and `TROUBLESHOOTING.md`
   say: this release does not read earlier databases. Keep the earlier
   binary to keep or export the old data; stop the service, move the data
   directory and backup root aside, start this release to create a new
   database, and redeploy the application. `cargo riffdb upgrade` only
   replaces binaries, and restores the previous ones on a refusal.
5. **Identity and reserved records.** The 0.3.0 identity stays ADR-0384
   decision 13's pair: the v2 marker at epoch 2, writer 4, minimum reader 4,
   and the permanent v1 fence marker, written first as a downgrade guard
   (that v0.2.5 refuses it rests on ADR-0384's reading **[R]**, not a pinned
   run). A store converted by a main build since WP-976 has this pair and a
   `V2ToV3` origin, so decision 2 refuses it. Catalog V1 and V2
   declarations, revision-1 records, `V2ToV3`, the V1 saga row and
   `Underivable` stay registered with frozen vectors as reserved identities
   (VER-007), with no writer or runtime reader; the version topology marks
   the catalog V2 and epoch-1 decoders retired.
6. **Conversion code goes.** WP-998 deletes everything only the conversion
   reaches: the `--convert-storage` mode and host, intake, dry run, marker
   raise and restore, cut, saga row conversion, post-cut retirement writer,
   catalog V2 recovery and predecessor validation, the epoch-1 reader, and
   their tests, fixture binaries and CI entries. WP-977 is cancelled unmerged.
7. **Upgrade tools go.** WP-998 deletes `riffdb storage upgrade` with and
   without `--online`, `riffdb server upgrade-check`, the
   `OnlineCompatibleAdvance`, `OnlineEpochUpgrade` and `OfflineInPlace`
   actions, every release edge (the release-pair table declares none), and
   the storage step of `scripts/release-source-upgrade`.
8. **Pinned binaries and allow-lists go.** WP-998 deletes
   `previous-binaries-v1.json`, `scripts/build-previous-binaries` and its CI
   job, `main-record-registries-v1.txt` and
   `scripts/generate-main-record-registries`. Evidence is the current
   release's frozen vectors (AGENTS.md); refusal fixtures are frozen marker
   bytes of each earlier identity, written beside a current store.
9. **The test leg.** ADR-0384 decision 6 stands: WP-970 makes V3 the only
   catalog, deletes the leg configuration, pending list and V3 leg, and keeps
   `scripts/check-catalog-v3-leg` as the witness that the default leg
   creates only catalog V3 stores.
10. **SPEC.** This record's acceptance commit replaces these passages whole:
    - AFC-005: "Before 1.0, a release whose durable format differs from an earlier release's MUST provide no upgrade path from it: it MUST refuse the earlier store, backup and archive as AFC-003 requires, and its release notes MUST state the break and that a new database must be created. Downgrade is not supported."
    - AFC-006: "Application export MUST remain a supported path for data out of a store on every release; before 1.0 no release defines an import of another format's export as an upgrade."
    - AFC-009: "A format refusal MUST state the retained and binary identities and the remedy, and no refusal MAY offer a force, ignore, reset or convert option."
    - AFC-013: "`.riffdb-format-v2` MUST record `(storage_epoch, physical_layout_version, min_reader_version, active_writer_version)` decoupled from SemVer release strings. Before 1.0 a binary MUST open a store only when its marker pair equals the binary's exactly and its catalog is V3 with origin `FreshV3`, deciding the markers before any engine open and catalog and origin before any marker or logical change, and MUST refuse every other store with the typed unsupported-format refusal, changing nothing; no marker is advanced at open. Engine repair of allocator state is not a logical mutation."
    - AFC-014: "Before 1.0 no epoch, catalog or writer transition has an online, offline, in-place or staged upgrade path. `cargo riffdb upgrade` MUST only replace binaries and verify post-start authenticated health, and when the new daemon refuses the store it MUST restore the previous binaries and report the refusal."
    - CVT-012: "The release daemon MUST refuse with the unsupported-format refusal, before any engine open and with every file unchanged, every marker inventory other than its own pair or no store (which Fresh V3 creation initialises); MUST open its pair with the ordinary repairing open and refuse, with markers and logical content unchanged, a store whose catalog is not V3 or whose origin is not `FreshV3`; MUST start after a crash of a running store; and MUST refuse an earlier backup or archive before replacing the target."
    - CVT-013: "Every store and backup of this release MUST carry the v1 fence marker beside the v2 marker, each with a frozen vector."
    - PRT-001: its final clause, from "; on a store converted", is deleted. PRT-009: "The frozen retirement vectors MUST decode byte-identically."
    - SGC-011: "The V2 saga encoding MUST round-trip its golden fixture, and a V1 saga row or frame, or a `.sagalog` file, on a catalog V3 store MUST be a typed format error."
    - CQA-016: "A binary on either side of the ADR-0380 replication protocol revision MUST refuse the other at the stream handshake with a typed outcome and no stall."
    - END-013 begins "The campaign MUST build a historied store on the candidate by the manifest's fixed history phase, then run that store for 24 hours", and its acceptance reads "missing history phase". END-016 loses its clause on an offline conversion. END-017 loses "and the upgrade outage".
    - VER-006 gains: "Before 1.0, a release that refuses every store of an earlier format (ADR-0399) retires that format's decoders in the same release; its release note is the notice, and its refusal fixtures are that format's frozen marker bytes."
    - VER-008: "Public compatibility guidance and every version-affecting release note MUST distinguish application migration, a same-format release, a format change that before 1.0 refuses earlier stores, source/API compatibility, and decoder retirement, naming affected artifacts, operator action and downgrade posture."
    - 13.5 "Explicit catalog binding", second paragraph: "Only Fresh V3 creation and the validated transition paths in ADR-0325 may establish V3 authority; no conversion from catalog V2 exists. Cache contents never certify authority. Publication and recovery require exact transition evidence and attributed allocator state, with no inferred admission, counter reuse, automatic promotion or change to recovery gates."
    - 13.5 "Native catalog cut", first paragraph: "No V2-to-V3 cut runs before 1.0 (ADR-0399). The `V2ToV3` variant stays registered with its frozen vector and has no writer; a store whose origin is not `FreshV3` is refused." In the same section the sentence beginning "Any explicit upgrade must preserve" is deleted, and the retirement paragraph loses "(for an earlier release's promotion, at the tail of the offline conversion)" and ends its sentence at "never covers another promotion."

    Withdrawn, never reused: CVT-006 to CVT-011, PRT-006, PRT-007, PRT-008, SGC-012 and END-022. WP-998 deletes each from `SPEC.md` and from every package's `requirements` in the commit that deletes its last tag, because a tag naming an undefined identifier fails coverage.
11. **Amended records, what remains.** ADR-0398: the instance identity is
    part of the format identity, so an older binary refuses the store at
    preflight; conversion mints nothing; a current-format store without an
    identity is corrupt and refused unchanged; a v1 role state is refused as
    invalid. ADR-0380 decision 19: no format 1 receipt reaches the new
    binary, so no offline abort or format 1 completion is built. ADR-0385:
    the pre-phase becomes a history phase the candidate runs on a fresh
    cluster in the manifest's fixed order (a promotion, re-bootstrap of the
    fenced node, a retirement, the online prune and journal recycle), then
    `riffdb cluster init` and member commands; the 0.2.5 binary and client,
    the conversion oracle and the upgrade-outage ceiling go, the freeze sum
    counts the history phase, and ADR-0386's pre-measurement row lists
    create, preflight, history phase, capacity probe, contract deployment
    and seeding. ADR-0387 decision 14: a 0.3.0 cluster forms from new stores
    by `cluster init`, bootstrap and `member add`; `voters` is refused with a
    remedy. ADR-0353 decision 3: the former primary re-attaches on restart.
12. **Acceptance mechanics.** The acceptance commit applies decision 10's
    rewordings and removes ADR-0377's obligations
    `upgrade-swap-lock-and-identity`, `upgrade-predecessor-identity`,
    `upgrade-predecessor-backup-root`, `upgrade-backup-root-invalid`,
    `upgrade-lock-probe-failed` and `upgrade-corrupt-journal-scoped` from its
    front matter, as ADR-0302 and ADR-0387 retired obligations.
13. **Release note.** "0.3.0 cannot open databases, backups or archives
    written by 0.2.5 or any earlier build, and provides no upgrade: it
    refuses them at startup with `RDB-FORMAT-0101 unsupported_format` and
    changes nothing. Keep the earlier binary to read old data, and create a
    new database for 0.3.0. Until 1.0.0, any release that changes the durable
    format does the same."

## Options considered

1. **Keep the offline conversion:** still needs WP-977, pinned binaries in
   CI and a new conversion per format change. Rejected by the ruling.
2. **Export/import as the upgrade:** needs a supported import that
   reconciles idempotency records, outcomes, audit and consumer positions,
   plus a tested ceremony per release. Rejected by the ruling; export stays
   as the way data leaves a store.
3. **Refusal:** chosen. One marker comparison, one typed error, no code
   that reads an earlier format.
4. **Keep `OnlineCompatibleAdvance`:** not trivial (a marker write at open,
   a follower path, an edge table, a simulated-marker campaign), and exact
   matching serves same-format releases equally. Rejected.

## Consequences

- Every v0.2.5 and main-build store, backup and archive must be recreated;
  downgrade is not supported. Before 1.0.0 every format-changing release is
  a reset for its users, and its release note says so.
- CI stops building earlier binaries; the conversion host, upgrade tools
  and their tests (well over 15,000 lines) leave the tree.
- The endurance campaign runs on history the candidate wrote. Proposed
  ADR-0392's converted-store first open (WP-992) loses its subject.
- **Sequence.** WP-977 cancelled. WP-970 (after WP-966 to WP-968) builds the
  open rule, refusal and obligation. WP-998 (after WP-970) removes the
  conversion and upgrade tools. WP-978 (after WP-998) removes the catalog V1
  and V2 running paths. WP-979 (after WP-978) documents the result.

## Standing design tests

- **Interface safety:** no flag, setting, environment variable, CLI, gRPC or
  MCP surface opens, converts, imports, advances or force-starts an earlier
  store, or selects a format or catalog. The refusal is typed, redacted and
  changes nothing, and the daemon never deletes or moves an old store, so an
  operator cannot lose old data by starting the new binary.
- **Scale:** one bounded marker read and comparison per database at start,
  then one origin-fact read on the ordinary open. No per-format branch,
  allow-list or earlier binary grows with releases.

## Checks

- WP-970's real-daemon boundary test, tagged CVT-012, proving the
  obligation over frozen markers of v0.2.5, main writers 1 and 2 and an
  unknown writer, a planted `V2ToV3` origin under the release pair, and a
  refused earlier backup and archive extension, with every file in the
  data directory and backup root byte-identical.
- WP-998's architecture check: no `convert-storage` argument, `storage
  upgrade` command, release edge or catalog V2 reader remains.
- `./scripts/check-catalog-v3-leg`, `./scripts/check-generated`,
  `./scripts/check-version-topology`, `./scripts/check-requirement-coverage`,
  `./scripts/check-adr-form`, `./scripts/check-adr-obligations`.
