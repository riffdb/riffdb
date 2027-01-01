//! Bounded, fail-closed in-memory watermark tracking the highest published
//! application commit sequence at which each entity type (and, when known,
//! `(entity_type, partition_hash)` pair) mutated.
//!
//! Any non-ordinary commit (direct redb write without entity-mutation evidence,
//! restore, migration, non-contiguous sequence jump, or map capacity overflow)
//! conservatively resets or widens the tracker so callers fall back to
//! authoritative changelog/rebuild verification.

use std::collections::HashMap;
use std::sync::RwLock;

use riffdb_types::{CommitSequence, EntityTypeId, PartitionKeyHash};

const MAX_TRACKED_ENTITY_TYPES: usize = 1_024;
const MAX_TRACKED_PARTITIONS: usize = 8_192;

#[derive(Default)]
struct EntityMutationTrackerState {
    /// Fail-closed floor: queries with `prior_head < tracking_since` return `false`.
    tracking_since: Option<CommitSequence>,
    /// Highest published application sequence observed contiguously without gaps.
    observed_head: Option<CommitSequence>,
    /// Highest commit sequence at which ANY row of `EntityTypeId` mutated.
    last_mutated_entity: HashMap<EntityTypeId, CommitSequence>,
    /// Highest commit sequence at which `EntityTypeId` mutated with ambiguous/overflowed
    /// partition attribution (conservative fallback to entity-level for that type).
    last_ambiguous_partition_entity: HashMap<EntityTypeId, CommitSequence>,
    /// Highest commit sequence at which `(EntityTypeId, PartitionKeyHash)` mutated.
    last_mutated_partition: HashMap<(EntityTypeId, PartitionKeyHash), CommitSequence>,
}

impl EntityMutationTrackerState {
    fn reset_to(&mut self, floor: Option<CommitSequence>) {
        self.tracking_since = floor;
        self.observed_head = floor;
        self.last_mutated_entity.clear();
        self.last_ambiguous_partition_entity.clear();
        self.last_mutated_partition.clear();
    }

    fn record_entity_mutation(
        &mut self,
        entity: EntityTypeId,
        partition: Option<PartitionKeyHash>,
        covered: CommitSequence,
    ) -> bool {
        if !self.last_mutated_entity.contains_key(&entity)
            && self.last_mutated_entity.len() >= MAX_TRACKED_ENTITY_TYPES
        {
            return false;
        }
        self.last_mutated_entity
            .entry(entity)
            .and_modify(|seq| {
                if covered > *seq {
                    *seq = covered;
                }
            })
            .or_insert(covered);

        match partition {
            Some(partition_hash) => {
                let key = (entity, partition_hash);
                if !self.last_mutated_partition.contains_key(&key)
                    && self.last_mutated_partition.len() >= MAX_TRACKED_PARTITIONS
                {
                    // Bounded memory: fall back to entity-level tracking for this entity.
                    self.mark_partition_ambiguous(entity, covered);
                } else {
                    self.last_mutated_partition
                        .entry(key)
                        .and_modify(|seq| {
                            if covered > *seq {
                                *seq = covered;
                            }
                        })
                        .or_insert(covered);
                }
            }
            None => {
                self.mark_partition_ambiguous(entity, covered);
            }
        }
        true
    }

    fn mark_partition_ambiguous(&mut self, entity: EntityTypeId, covered: CommitSequence) {
        self.last_ambiguous_partition_entity
            .entry(entity)
            .and_modify(|seq| {
                if covered > *seq {
                    *seq = covered;
                }
            })
            .or_insert(covered);
    }
}

#[derive(Default)]
pub(crate) struct EntityMutationTracker {
    state: RwLock<EntityMutationTrackerState>,
}

impl EntityMutationTracker {
    /// Records one contiguous published application command batch.
    ///
    /// If `mutated` is `None` (defensive fallback when mutation attribution
    /// could not be established) or `predecessor != observed_head`, the tracker
    /// resets fail-closed to `covered`.
    pub(crate) fn record_application_publication(
        &self,
        predecessor: Option<CommitSequence>,
        covered: CommitSequence,
        mutated: Option<&[(EntityTypeId, Option<PartitionKeyHash>)]>,
    ) {
        let Ok(mut state) = self.state.write() else {
            return;
        };
        let Some(mutated) = mutated else {
            state.reset_to(Some(covered));
            return;
        };
        if predecessor.is_some_and(|pred| covered <= pred) {
            state.reset_to(Some(covered));
            return;
        }
        let contiguous = match (state.observed_head, predecessor) {
            (Some(obs), Some(pred)) => obs == pred,
            (None, None) => true,
            _ => false,
        };
        if !contiguous {
            // Re-anchor at `predecessor` so `(predecessor, covered]` is proven
            // with zero gaps while anything `< predecessor` stays fail-closed.
            state.reset_to(predecessor.or(Some(covered)));
        } else if state.tracking_since.is_none() {
            state.tracking_since = predecessor.or(Some(covered));
        }
        state.observed_head = Some(covered);
        for &(entity, partition) in mutated {
            if !state.record_entity_mutation(entity, partition, covered) {
                state.reset_to(Some(covered));
                return;
            }
        }
    }

    /// Records a service-audit / administrative publication that touched no entity rows.
    pub(crate) fn record_no_entity_publication(
        &self,
        predecessor: Option<CommitSequence>,
        covered: Option<CommitSequence>,
    ) {
        let Ok(mut state) = self.state.write() else {
            return;
        };
        if covered != predecessor {
            // Unexpected application head movement in a non-command publication: fail closed.
            state.reset_to(covered);
        }
    }

    /// Conservatively invalidates all tracked history (used for direct redb
    /// commits without per-entity attribution such as restore, migration, or
    /// hardened two-phase writes).
    pub(crate) fn invalidate_fail_closed(&self) {
        if let Ok(mut state) = self.state.write() {
            state.reset_to(None);
        }
    }

    /// Returns `true` ONLY when this tracker proves with zero gaps that neither
    /// `(entity_id, partition_hash)` nor any `dependency_entities` mutated in
    /// `(prior_head, head]`.
    #[must_use]
    pub(crate) fn partition_unchanged_in_range(
        &self,
        prior_head: CommitSequence,
        head: CommitSequence,
        entity_id: EntityTypeId,
        partition_hash: PartitionKeyHash,
        dependency_entities: &[EntityTypeId],
    ) -> bool {
        if prior_head >= head {
            return prior_head == head;
        }
        let Ok(state) = self.state.read() else {
            return false;
        };
        if !state
            .tracking_since
            .is_some_and(|since| prior_head >= since)
        {
            return false;
        }
        if !state.observed_head.is_some_and(|obs| head <= obs) {
            return false;
        }
        for dep in dependency_entities {
            if state
                .last_mutated_entity
                .get(dep)
                .is_some_and(|&seq| seq > prior_head)
            {
                return false;
            }
        }
        // Fast path 1: the entity type itself never mutated in `(prior_head, head]`.
        if state
            .last_mutated_entity
            .get(&entity_id)
            .is_none_or(|&seq| seq <= prior_head)
        {
            return true;
        }
        // Fast path 2: mutations to `entity_id` occurred only in other partitions.
        if state
            .last_ambiguous_partition_entity
            .get(&entity_id)
            .is_some_and(|&seq| seq > prior_head)
        {
            return false;
        }
        state
            .last_mutated_partition
            .get(&(entity_id, partition_hash))
            .is_none_or(|&seq| seq <= prior_head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_types::{AggregateTypeId, PartitionKeyBuilder, hash_partition_key};

    fn seq(v: u64) -> CommitSequence {
        CommitSequence::new(v).expect("nonzero")
    }

    fn ent(v: u32) -> EntityTypeId {
        EntityTypeId::new(v).expect("nonzero")
    }

    fn part(tag: u8) -> PartitionKeyHash {
        let mut b = PartitionKeyBuilder::new(AggregateTypeId::first());
        b.push_uuid(&[tag; 16]).expect("uuid");
        hash_partition_key(b.finish().expect("part").as_bytes())
    }

    #[test]
    fn tracks_cross_entity_and_cross_partition_isolation_fail_closed() {
        let tracker = EntityMutationTracker::default();
        let search_doc = ent(1);
        let billing_inv = ent(2);
        let team_member = ent(3);
        let org_a = part(1);
        let org_b = part(2);

        // Initial seed commits 1..=2.
        tracker.record_application_publication(None, seq(1), Some(&[(search_doc, Some(org_a))]));
        tracker.record_application_publication(
            Some(seq(1)),
            seq(2),
            Some(&[(search_doc, Some(org_b))]),
        );

        // Unrelated entity commit at seq 3 (BillingInvoice in org_b).
        tracker.record_application_publication(
            Some(seq(2)),
            seq(3),
            Some(&[(billing_inv, Some(org_b))]),
        );
        assert!(tracker.partition_unchanged_in_range(seq(2), seq(3), search_doc, org_a, &[]));
        assert!(tracker.partition_unchanged_in_range(
            seq(2),
            seq(3),
            search_doc,
            org_a,
            &[team_member]
        ));

        // Same entity commit in org_b at seq 4: org_a stays unchanged, org_b invalidates!
        tracker.record_application_publication(
            Some(seq(3)),
            seq(4),
            Some(&[(search_doc, Some(org_b))]),
        );
        assert!(tracker.partition_unchanged_in_range(seq(2), seq(4), search_doc, org_a, &[]));
        assert!(!tracker.partition_unchanged_in_range(seq(2), seq(4), search_doc, org_b, &[]));

        // Policy dependency entity mutated at seq 5: org_a with dependency invalidates!
        tracker.record_application_publication(
            Some(seq(4)),
            seq(5),
            Some(&[(team_member, Some(org_b))]),
        );
        assert!(tracker.partition_unchanged_in_range(seq(2), seq(5), search_doc, org_a, &[]));
        assert!(!tracker.partition_unchanged_in_range(
            seq(2),
            seq(5),
            search_doc,
            org_a,
            &[team_member]
        ));

        // Ambiguous partition mutation on search_doc at seq 6: conservatively invalidates org_a too,
        // while leaving billing_inv unchanged!
        tracker.record_application_publication(Some(seq(5)), seq(6), Some(&[(search_doc, None)]));
        assert!(!tracker.partition_unchanged_in_range(seq(5), seq(6), search_doc, org_a, &[]));
        assert!(tracker.partition_unchanged_in_range(seq(5), seq(6), billing_inv, org_b, &[]));

        // Fail-closed invalidation clears tracked floor.
        tracker.invalidate_fail_closed();
        assert!(!tracker.partition_unchanged_in_range(seq(5), seq(6), billing_inv, org_b, &[]));

        // Next contiguous publication at seq 7 with predecessor 6 re-anchors at 6:
        // `(6, 7]` is proven cleanly while `< 6` remains fail-closed.
        tracker.record_application_publication(
            Some(seq(6)),
            seq(7),
            Some(&[(billing_inv, Some(org_b))]),
        );
        assert!(tracker.partition_unchanged_in_range(seq(6), seq(7), search_doc, org_a, &[]));
        assert!(!tracker.partition_unchanged_in_range(seq(5), seq(7), search_doc, org_a, &[]));
    }
}
