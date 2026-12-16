---
adr: "0437"
title: Exact Provider Snapshot Ownership Is Isolated From Protected Rebuild Budgets
status: accepted
tier: guarantee
date: 2026-12-15
accepted: "2026-12-15"
acceptance: 'maintainer, in session, 2026-12-15: "i approve"'
requires: [ADR-0427, ADR-0266, ADR-0173, ADR-0435]
amends:
  - ADR-0266 Decisions 2 and 3, by accounting shared native storage-snapshot and source-pin custody in a separate compiled snapshot-ownership ledger bounded at EXACT_PROVIDER_BUDGET_BYTES rather than drawing it from the 1-GiB provider work and state budget, and by detaching composite read views from idle slots' retained resume pins.
supersedes: []
requirements: [RAP-006, RAP-007, FTS-007]
packages: [WP-1035]
obligations:
  - id: OBL-0437-1
    package: WP-1035
    proof: protected_text_rebuild_ignores_hidden_uncheckpointed_write_volume
    says: 'Under production Group durability and a tight free ProviderBudget window strictly smaller than a burst of uncheckpointed hidden writes, a protected tokenized text-index rebuild over a caller''s visible rows returns the exact same Found answer with and without the hidden write burst, never refusing with Capacity or QueryUnavailable.'
  - id: OBL-0437-2
    package: WP-1035
    proof: protected_text_rebuild_ignores_hidden_payload_size
    says: 'In the real-daemon Group-durability payload non-interference proof, the fixture''s free ProviderBudget window is tightened below one 500 x 64 KiB hidden page (no longer padded to 128 MiB for uncheckpointed snapshot ownership), and 1-byte versus 64 KiB hidden payloads return identical answers.'
  - id: OBL-0437-3
    package: WP-1035
    proof: idle_provider_slot_releases_uncheckpointed_overlay_after_selection
    says: 'Once a provider slot finishes rebuilding over an uncheckpointed overlay and becomes idle, its retained resume pin drops the composite read view and snapshot-ownership charge to zero while preserving V3 delta catch-up.'
review_triggers:
  - Uncheckpointed overlay or changelog-suffix ownership is charged back into ProviderBudget or counted toward a protected rebuild's Capacity refusal.
  - A retained idle provider slot pins a composite read view or redb read transaction past selection.
  - Any request, contract, or configuration surface lets a caller or operator select or disable snapshot-ownership accounting.
---
# ADR-0437: Exact Provider Snapshot Ownership Is Isolated From Protected Rebuild Budgets

## Context

Under `ADR-0266`, all five exact-provider families share one compiled 1 GiB
`ProviderBudget` (`EXACT_PROVIDER_BUDGET_BYTES`) covering provider state,
decoded checkpoints, retained epochs, rebuild scratch, and retired owners.
Today `ProviderSnapshotOwnership::admit` also charges shared native
storage-snapshot custody—including the database-wide uncheckpointed journal
overlay (`MAX_COMPOSITE_OVERLAY_BYTES = 256 MiB`) and V3 changelog suffix
(`MAX_JOURNAL_SUFFIX_BYTES = 256 MiB`)—against that same 1 GiB `ProviderBudget`,
and idle selected slots retain `RedbDerivedSourcePin` handles that keep those
composite read views pinned past selection.

Under `CoordinatorDurability::Group` (`Standard` profile), uncheckpointed
writes from other principals—including writes hidden from a protected caller
under `ADR-0427` (`RAP-006`, `RAP-007`)—inflate that shared snapshot charge
(`60–80 MiB` for 500 hidden 64 KiB rows; up to `~530 MiB` at the store's hard
overlay and suffix ceilings). Charging that database-wide write volume against
`ProviderBudget` lets hidden writes starve a protected rebuild's free budget
and causes `SourceRowsWork::classify_observed_failure` (`FTS-007`, `WP-1033`)
to misclassify a sole protected rebuild as permanent `RebuildFailure::Capacity`
(`QueryUnavailable`) solely because of recent uncheckpointed hidden writes.

## Decision

1. **Separate compiled snapshot-ownership ledger.** Move
   `ProviderSnapshotOwnership` (shared native custody of redb primary/derived
   engine caches, checkpoint roots, history resolver, composite view metadata,
   uncheckpointed journal overlay, and V3 changelog suffix) out of
   `ProviderBudget` into a separate process-wide, compiled, non-configurable
   snapshot-ownership ledger (`ProviderOwnershipGraph::snapshot_budget`) bounded
   at `EXACT_PROVIDER_BUDGET_BYTES` (1 GiB). Every provider snapshot pin
   (`pin_admitted_v1`, `pin_derived_source_admitted_v1`) still runs full
   physical-sharing admission against `snapshot_budget`; no un-admitted `pin()`
   is introduced on provider rebuild or catch-up paths.
2. **Provider work and state budget stays isolated from hidden write volume.**
   `ProviderBudget` (1 GiB) accounts exclusively for provider-owned state,
   decoded checkpoints, retained epochs, build/catch-up scratch
   (`SourceRowsWork`, bounded per-page key/record reads, policy-admission
   scratch, and transient receipt decoding), and retired provider owners.
   Uncheckpointed hidden writes charge zero bytes to `ProviderBudget` and never
   contribute to `SourceRowsWork`'s `RebuildFailure::Capacity` classification.
3. **Idle provider slots detach composite read views.** Add a lightweight
   resume-only state on `RedbDerivedSourcePin` (retaining lineage, history,
   `Arc<Position>` in `DerivedSourcePins`, and store identity `pins`, while
   dropping `RedbReadAccess` and `ProviderSnapshotOwnership`). Once a provider
   slot finishes building or catching up and stores its pin (`SelectedSource`,
   `TokenizedTextSlot`, `LongPatternSlot`), it detaches the snapshot view
   immediately. Because `next_pin.receipts_after_admitted_v1(prior_pin, ...)`
   reads only `next_pin`'s fresh snapshot and `prior_pin`'s position, idle
   slots keep full V3 delta catch-up and reclamation flooring while pinning
   zero composite overlays and zero snapshot-ownership bytes.
4. **Transient refusal only on snapshot-budget saturation.** A single live
   composite view's worst-case snapshot charge is strictly bounded below 1 GiB
   (`256 MiB` overlay ceiling + `256 MiB` suffix ceiling + `16 MiB` redb caches
   + metadata). Only concurrent active workers pinning distinct retired
   full-ceiling generations can contend on `snapshot_budget`; any refusal from
   `snapshot_budget` maps strictly to transient `Unavailable` /
   `RebuildFailure::Transient` (never permanent `RebuildFailure::Capacity`) and
   recovers once in-flight workers drop their snapshots.
5. **No accepted inference added.** Because this decision closes the
   hidden-write-volume refusal channel on `ProviderBudget`, `docs/security/ROW-SECURITY.md`
   and `ADR-0427`'s list of accepted inferences remain unchanged.

## Options considered

1. **Separate compiled snapshot-ownership ledger + idle-slot view detachment
   (selected):** Closes both the shared-budget starvation channel and the
   sole-rebuild false `Capacity` refusal, eliminates idle-slot retention of
   retired overlays across up to 256 slots, keeps all physical-sharing
   accounting intact with zero new public surfaces, and allows tightening the
   `WP-1026` payload fixture's free window below one 500 × 64 KiB hidden page.
2. **Admit uncheckpointed hidden-write refusals as an accepted inference in
   `ROW-SECURITY.md`:** Avoids changing ownership plumbing, but weakens
   `ADR-0427`'s availability non-interference guarantee by letting unrelated
   hidden write bursts turn a protected caller's small partition into a
   permanent `QueryUnavailable` refusal, and leaves 256 idle slots pinning
   retired overlays in RAM. Rejected.
3. **Carve a sub-slice out of the single 1 GiB `ProviderBudget` (e.g., 512 MiB
   snapshot + 512 MiB provider):** Reduces the provider rebuild ceiling below
   `ADR-0266`'s 1 GiB guarantee (risking `WP-1033`'s 100,000-row partition
   ceiling) and would still allow a 530 MiB ceiling-sized composite view to
   exhaust the 512 MiB slice. Rejected.
4. **Stop charging uncheckpointed overlays altogether:** Removes the channel
   but leaves retired composite views held by slow concurrent workers unbounded
   in memory. Rejected.

## Consequences

- Protected derived rebuilds (`ExactText`, `TokenizedText`, `Predicate`,
  `NullablePredicate`, `LongPattern`) see the full 1 GiB `ProviderBudget`
  independent of recent uncheckpointed hidden write volume.
- Idle provider slots no longer pin retired composite views or redb read
  transactions in memory; steady-state snapshot-ownership bytes return to zero
  between active rebuilds and queries.
- Worst-case process memory for active provider snapshot custody is bounded by
  a compiled 1 GiB ledger alongside the 1 GiB `ProviderBudget`, with one live
  composite view already bounded below ~530 MiB by storage hard ceilings.
- No wire, proto, contract, CLI, MCP, SDK, durable format, or configuration
  surface changes.

## Standing design tests

- **Interface safety:** No request, contract, or configuration surface lets a
  caller, contract author, or operator select budgets, bypass snapshot
  admission, or opt out of isolation. Policy-before-observation, fresh
  authorization, and typed refusals remain unchanged.
- **Scale:** Snapshot ownership stays strictly bounded by the compiled
  `EXACT_PROVIDER_BUDGET_BYTES` (1 GiB) ceiling and the store's compiled
  overlay (`256 MiB`) and suffix (`256 MiB`) caps; idle slots retain O(1)
  resume metadata (~128 bytes per slot, bounded by 256 slots per family);
  provider work and state remain bounded by `ProviderBudget` (1 GiB) and
  per-partition row bounds.

## Checks

- `OBL-0437-1`: `protected_text_rebuild_ignores_hidden_uncheckpointed_write_volume`
  (real `riffdbd`, `CoordinatorDurability::Group`, verified RED before fix and
  GREEN after fix, tagged `RAP-006, RAP-007, FTS-007`).
- `OBL-0437-2`: `protected_text_rebuild_ignores_hidden_payload_size` with the
  fixture's free `ProviderBudget` window tightened from 128 MiB to 16 MiB
  (strictly below one 500 × 64 KiB = 32 MiB hidden page), verified RED before
  fix and GREEN after fix.
- `OBL-0437-3`: `idle_provider_slot_releases_uncheckpointed_overlay_after_selection`
  (real `riffdbd`, `CoordinatorDurability::Group`, proving snapshot-ownership
  bytes drop to zero once a selected slot is idle while V3 delta catch-up still
  advances from the detached resume pin).
- Storage unit tests in `derived_source_pin.rs` and
  `owned_snapshot_overlay_ownership_tests.rs` proving detached resume pins
  release `ProviderSnapshotOwnership`, preserve `DerivedSourcePins` reclamation
  flooring, and continue working as `previous` in `receipts_after_admitted_v1`.
- `./scripts/acceptance --wp WP-1035` and `tests/grpc/hidden_row_noninterference`.
