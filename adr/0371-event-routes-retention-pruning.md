---
adr: "0371"
title: Reclaim EVENT_ROUTES rows during history retention pruning
status: accepted
date: 2026-11-19
acceptance: "Delegated human approval in cumulative review decisions (Wave 3, 2026-11-19)"
tier: guarantee
requirements: []
packages: []
obligations: []
---

## Context

Review finding P-10 identified that `EVENT_ROUTES` grew without bound even when
history retention pruned `COMMITS`, `EVENTS`, `OUTBOX`, and `OUTBOX_STATUS`:

1. `materialize_retained_capsule_views` inserted new `EVENT_ROUTES` rows for
   every event in a pruned command segment instead of deleting them.
2. Offline prune, online direct prune, and online journaled prune never deleted
   `EVENT_ROUTES` rows for pruned commits, and `TransientIndexDelta::HistoryPruned`
   never trimmed the in-memory `event_routes` cache.
3. Because `EVENT_ROUTES` is keyed by `(partition_hash, event_id)`, retained
   dead routes slowed every complete startup scan and bloated disk usage
   linearly with lifetime event count.

## Decision

1. **Reclaim `EVENT_ROUTES` in O(#pruned_events) across all three prune paths:**
   - Stop materializing `EVENT_ROUTES` rows in `materialize_retained_capsule_views`.
   - Before deleting `COMMITS` and `EVENTS` for a pruned subrange `[first, last]`,
     derive the exact `encode_event_route_key(partition_hash, event_id)` keys
     from the commits and events already loaded for `[first, last]` and delete
     them from `EVENT_ROUTES` in offline prune, online direct prune, and online
     journaled prune (`PreparedPrune`).
2. **Close the V4 journal retention frame on `JournalTable::EventRoutes` deletes:**
   - Reclassify `JournalTable::EventRoutes` in `retention_prune_mutation_is_closed`
     as DELETE-only and verify in `RetentionPruneShape::observe` that every
     deleted route's `event.commit_sequence()` falls within
     `[tombstone.first_sequence(), tombstone.last_sequence()]`.
3. **Keep transient caches and startup validation consistent:**
   - `TransientIndexState::prune_history` removes entries with
     `event_id.commit_sequence() <= through` from `self.event_routes`.
   - `startup::inspect_event_route_row` rejects any remaining `EVENT_ROUTES` row
     at or below the retention watermark as `StructuralFindingCode::CrossLinkMismatch`.

## Interface-Safety Design Test

Applications cannot observe or delete arbitrary route rows. Retention still
fences behind `consumer_low_water`, `undelivered_outbox_low_water`,
`follower_low_water` (including `ArchiveAcknowledgement` holds), and operator
holds; replays below the watermark continue to fail closed with `HistoryPruned`.

## Consequences

- `EVENT_ROUTES` storage and startup scan cost stay proportional to retained
  events rather than lifetime events.
- Journaled retention prune frames carry exact `EventRoutes` deletes validated
  by the closed frame shape checker.

## Checks

- `tests/storage_recovery/online_retention.rs` (all online/offline prune & startup validation tests)
- `crates/riffdb-storage-redb/src/journal/retention_frame.rs` (closed prune shape tests)
