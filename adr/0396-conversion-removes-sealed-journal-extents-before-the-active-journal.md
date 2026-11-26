---
adr: "0396"
title: Conversion Removes Sealed Journal Extents Before the Active Journal
status: superseded
tier: guarantee
date: 2026-11-24
accepted: 2026-11-24
acceptance: 'maintainer, in session, 2026-11-24: exact text accepted as it stands at 28431974b'
requires: [ADR-0384]
amends:
  - ADR-0384 decision 10 (ii)(c) by reordering the journal-file removal so the sealed extents and the locator snapshot go before the active journal and its siblings (decision 1).
supersedes: []
superseded_by: [ADR-0399]
requirements: [CVT-007]
packages: [WP-969]
# No deferred obligation. The proof is the existing pending requirement
# CVT-007, owned by WP-969, whose wording already requires that at each process
# cut the writing binary serves the store and a rerun completes it.
obligations: []
review_triggers:
  - Any journal file or the locator snapshot is removed before every stub is hydrated and verified.
  - The active journal is removed while a sealed extent or the locator snapshot remains.
  - A process cut inside the removal leaves a store that the binary that wrote it cannot serve and stop cleanly, or that a rerun cannot complete.
---
# ADR-0396: Conversion Removes Sealed Journal Extents Before the Active Journal

## Context

ADR-0384 decision 10 (ii)(c) has the conversion host remove, after hydration,
the active journal, checkpoint, spare, preparing spare, sealing, recycled and
every `sealed.N` file in generation order, then the locator snapshot, and
requires every sub-step to leave a store that v0.2.5 opens. Decision 18 makes
starting the old binary after a failed conversion a supported action, and SPEC
`CVT-007` requires that at each process cut the writing binary serves the store
and a rerun completes it.

WP-969 ran the production host over a store written and killed by the pinned
v0.2.5 binary, with process cuts. After the first removal (the active journal
gone; `sealed.00000000000000000001` and the locator snapshot present), v0.2.5
serves the store identically but its clean stop fails (`RDB-LOG-0004`,
`cause=graph_shutdown`). Once v0.2.5 has served it, it has created a fresh
active journal and preparing spare beside the old sealed extent and locator
snapshot; v0.2.5 reopens that store, but the host's step (ii)(a) recovery
refuses it as `CorruptData`, so a rerun cannot complete and only a restore
recovers. Removing the sealed extents first, the sealed extents then the locator
snapshot, or the locator snapshot alone, left in each case a store that v0.2.5
served identically and stopped cleanly, and whose rerun completed. The ADR order
therefore violates `CVT-007` and decision 18.

## Decision

1. **Removal order.** Step (ii)(c) removes, in this order: every `sealed.N`
   file in generation order; then the locator snapshot; then the active
   journal, checkpoint, spare, preparing spare, sealing and recycled files.
   Each removal is followed by nothing else until (d) fsyncs the parent
   directory, exactly as ADR-0384 states for its order.
2. **Unchanged.** No journal file or the locator snapshot is removed before
   every `COMMITS` and `HISTORY` stub is hydrated and verified (step (ii)(b)).
   The `.sagalog` stays. Steps (a), (b) and (d), the marker rules, the rerun
   rules and every later step of ADR-0384 decision 10 are unchanged.
3. **Proof.** `CVT-007`, owned by WP-969, is proved with the new order: at
   every process cut inside (ii)(c), and after each removal, the pinned binary
   that wrote the store starts, serves the store byte-identically and stops
   cleanly, and a host rerun from the state that start leaves completes the
   conversion. No requirement text changes.

## Options considered

1. **Keep the ADR order and require a restore after a cut inside (c) followed
   by an old-binary start:** contradicts decision 18 and `CVT-007`. Rejected.
2. **Teach the host's recovery to accept a fresh journal beside an old sealed
   extent:** adds predecessor recovery logic for a state the writer itself
   produces only under the faulty order. Rejected.
3. **Remove the sealed extents and the locator snapshot first:** chosen; every
   intermediate state is one the old binary already handles.

## Consequences

- WP-969 implements step (ii)(c) in this order and proves each cut against the
  pinned binaries.
- No durable format, marker, record or public surface changes.

## Standing design tests

- **Interface safety:** no surface selects or skips a removal; the order is
  fixed in the host.
- **Scale:** the removal touches a bounded, fixed set of files per store.

## Checks

- WP-969's process-cut test in `tests/storage_recovery/` over stores written
  by the pinned binaries, tagged `CVT-007`, covering a cut after each removal
  and an old-binary start, clean stop and rerun from each.
- `./scripts/check-adr-form`, `./scripts/check-adr-obligations`.
