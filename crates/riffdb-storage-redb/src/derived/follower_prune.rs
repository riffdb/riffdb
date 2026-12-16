//! Follower sidecar rollover (D19) and D20 discard before applying a
//! closure-breaking replicated prune or source-object deletion (`ADR-0392` D11).
//!
//! A follower never refuses an authoritative replicated prune frame because of
//! derived state in `<db>.derived`. Before committing a batch that advances
//! `META_RETENTION_WATERMARK` or deletes any `ProjectionSourceObjects` row:
//! - For every projection identity in `<db>.derived` whose retained generation
//!   would lose closure under the incoming prune, attempt D19 rollover from the
//!   replicated covering authoritative source in redb (`AllocateRebuild` ->
//!   `seed_candidate_from_authoritative_source` -> `PublishCandidate` when at
//!   head).
//! - Whenever a covering source is not yet present in redb, the identity's
//!   candidate cannot be reused, or rollover cannot complete cleanly, fall back
//!   to D20 discard of that identity's `<db>.derived` state so the follower's
//!   projection worker rebuilds it cleanly from the replicated source after the
//!   prune commits.

use std::collections::BTreeSet;
use std::ops::Deref as _;
use std::sync::Arc;

use redb::ReadableTable;
use riffdb_storage_api::proto_codec::decode_retention_watermark_v1;
use riffdb_storage_api::{
    AuthoritativeMutationV3, AuthoritativeNamespaceV1 as N1, AuthoritativeNamespaceV3 as N3,
    AuthoritativeTransactionV3, GenerationSourceBaseV1, ProjectionControlOperation,
    ProjectionControlResult, ProjectionGenerationPosition, ProjectionSeedResult, StorageError,
    StoredProjectionControlV1,
};
use riffdb_types::{FrontierPosition, ProjectionSourceWorkingBudgetV1};

use super::binding::discard_sidecar_identities;
use super::source_base;
use crate::codec::{
    decode_active_catalog_pointer_v1, decode_contract_bundle_v1, decode_projection_control_v1,
};
use crate::keys::{decode_projection_frontier_key, encode_contract_bundle_key};
use crate::layout::{CATALOG_ACTIVE, CATALOG_ACTIVE_KEY, CONTRACT_BUNDLES, PROJECTION_FRONTIER};
use crate::source_keys::source_object_key;
use crate::source_reader::read_selected_source;
use crate::store::{RedbFollowerProjectionPorts, RedbReadAccess, SharedRedb};

/// Prune or source-object deletion intent extracted from a replicated batch.
#[derive(Debug, Default)]
pub(crate) struct ReplicatedPruneIntent {
    pub(crate) new_watermark: Option<u64>,
    pub(crate) deleted_source_object_keys: BTreeSet<Vec<u8>>,
}

impl ReplicatedPruneIntent {
    /// Returns true if any receipt in the batch advances the retention watermark
    /// or deletes a `ProjectionSourceObjects` row.
    #[must_use]
    pub(crate) fn is_prune_or_gc(&self) -> bool {
        self.new_watermark.is_some() || !self.deleted_source_object_keys.is_empty()
    }

    pub(crate) fn observe_receipt(&mut self, receipt: &AuthoritativeTransactionV3) {
        for mutation in receipt.mutations() {
            self.observe_mutation(mutation);
        }
    }

    fn observe_mutation(&mut self, mutation: &AuthoritativeMutationV3) {
        if mutation.namespace().as_v1() == Some(N1::RetentionWatermark) {
            if let Some(value) = mutation.value()
                && let Ok(decoded) = decode_retention_watermark_v1(value)
            {
                let seq = decoded.into_parts().0.watermark_sequence();
                self.new_watermark = Some(self.new_watermark.map_or(seq, |prev| prev.max(seq)));
            }
        } else if mutation.namespace() == N3::ProjectionSourceObjects && mutation.value().is_none()
        {
            self.deleted_source_object_keys
                .insert(mutation.key().to_vec());
        }
    }
}

/// Returns true if any receipt in `receipts` carries a retention watermark update
/// or a `ProjectionSourceObjects` deletion.
#[must_use]
pub(crate) fn receipts_contain_prune_or_gc(receipts: &[AuthoritativeTransactionV3]) -> bool {
    first_prune_or_gc_receipt_index(receipts).is_some()
}

/// Returns the index of the first receipt in `receipts` carrying a retention
/// watermark update or a `ProjectionSourceObjects` deletion.
#[must_use]
pub(crate) fn first_prune_or_gc_receipt_index(
    receipts: &[AuthoritativeTransactionV3],
) -> Option<usize> {
    receipts.iter().position(|receipt| {
        let mut intent = ReplicatedPruneIntent::default();
        intent.observe_receipt(receipt);
        intent.is_prune_or_gc()
    })
}

/// Prepares `<db>.derived` before applying a replicated prune or source-GC batch.
///
/// Never returns an error that blocks authoritative frame application (`ADR-0392` D11):
/// any non-fatal rollover failure degrades to D20 discard of the uncovered identity.
pub(crate) fn prepare_sidecar_for_replicated_prune(
    shared: &Arc<SharedRedb>,
    intent: &ReplicatedPruneIntent,
) {
    if !intent.is_prune_or_gc() {
        return;
    }
    let _ = prepare_inner(shared, intent);
}

struct CapturedControl {
    control: StoredProjectionControlV1,
    published_base: Option<GenerationSourceBaseV1>,
    candidate_base: Option<GenerationSourceBaseV1>,
}

fn prepare_inner(
    shared: &Arc<SharedRedb>,
    intent: &ReplicatedPruneIntent,
) -> Result<(), StorageError> {
    let primary = RedbReadAccess::Durable(shared.capture_checkpoint_root()?);
    let current_watermark = crate::retention::watermark_at_access(&primary)?;
    let effective_watermark = intent
        .new_watermark
        .unwrap_or(current_watermark)
        .max(current_watermark);
    let head = primary.application_frontier()?.map_or(
        FrontierPosition::BeforeFirst,
        FrontierPosition::AppliedThrough,
    );
    let event_free_prefix = effective_watermark == 0
        || crate::store::pruned_range_is_event_free_access(&primary, 0, effective_watermark)
            .unwrap_or(false);
    let active_bundle_bytes = read_active_bundle_bytes(&primary)?;

    let derived = shared.begin_derived_read()?;
    let controls_table = match derived.transaction.open_table(PROJECTION_FRONTIER) {
        Ok(table) => table,
        Err(_) => return Ok(()),
    };
    let budget = ProjectionSourceWorkingBudgetV1::new();
    let mut captured = Vec::new();
    for entry in controls_table.iter().map_err(|_| super::corrupt())? {
        let (raw_key, raw_value) = entry.map_err(|_| super::corrupt())?;
        let Ok(frontier_key) = decode_projection_frontier_key(raw_key.value()) else {
            continue;
        };
        let Ok(decoded) = decode_projection_control_v1(raw_value.value()) else {
            continue;
        };
        let control = decoded.into_parts().0;
        if control.identity() != frontier_key.identity() {
            continue;
        }
        let published_base = control
            .published()
            .and_then(|pos| {
                source_base::read_read(
                    &derived.transaction,
                    control.identity(),
                    pos.generation(),
                    pos.frontier(),
                    &budget,
                )
                .ok()
                .flatten()
            })
            .map(|b| (*b).clone());
        let candidate_base = control
            .candidate()
            .and_then(|pos| {
                source_base::read_read(
                    &derived.transaction,
                    control.identity(),
                    pos.generation(),
                    pos.frontier(),
                    &budget,
                )
                .ok()
                .flatten()
            })
            .map(|b| (*b).clone());
        captured.push(CapturedControl {
            control,
            published_base,
            candidate_base,
        });
    }
    drop(controls_table);
    drop(derived);
    drop(primary);

    if captured.is_empty() {
        return Ok(());
    }

    let ports = RedbFollowerProjectionPorts::from_shared(Arc::clone(shared));
    let mut discard_identities = Vec::new();

    for item in captured {
        let published_ok = item.control.published().is_none_or(|pos| {
            position_keeps_closure(
                pos,
                item.published_base.as_ref(),
                effective_watermark,
                event_free_prefix,
                &intent.deleted_source_object_keys,
            )
        });
        let candidate_ok = item.control.candidate().is_none_or(|pos| {
            position_keeps_closure(
                pos,
                item.candidate_base.as_ref(),
                effective_watermark,
                event_free_prefix,
                &intent.deleted_source_object_keys,
            )
        });
        if published_ok && candidate_ok {
            continue;
        }

        // Only attempt D19 rollover when the identity has an active bundle
        // schema, no conflicting uncovered candidate, and a covering replicated
        // source already durable in redb that will survive this batch.
        let rolled_over = if item.control.candidate().is_none()
            && item.control.published().is_some()
            && let Some(bundle_bytes) = active_bundle_bytes.as_deref()
        {
            try_rollover_identity(
                &ports,
                &item.control,
                bundle_bytes,
                head,
                effective_watermark,
                &intent.deleted_source_object_keys,
            )
        } else {
            false
        };

        if !rolled_over {
            discard_identities.push(item.control.identity().clone());
        }
    }

    if !discard_identities.is_empty()
        && let Ok(derived_db) = shared.derived_database()
    {
        let _ = discard_sidecar_identities(derived_db, &discard_identities);
    }

    Ok(())
}

fn position_keeps_closure(
    position: ProjectionGenerationPosition,
    base: Option<&GenerationSourceBaseV1>,
    effective_watermark: u64,
    event_free_prefix: bool,
    deleted_source_object_keys: &BTreeSet<Vec<u8>>,
) -> bool {
    if position.frontier() == FrontierPosition::BeforeFirst {
        return effective_watermark == 0 || event_free_prefix;
    }
    match base {
        Some(base) => {
            let key = source_object_key(base.reference().locator());
            !deleted_source_object_keys.contains(key.as_slice())
                && (effective_watermark == 0 || base.applied_through().get() >= effective_watermark)
        }
        None => effective_watermark == 0 || event_free_prefix,
    }
}

fn try_rollover_identity(
    ports: &RedbFollowerProjectionPorts,
    control: &StoredProjectionControlV1,
    active_bundle_bytes: &[u8],
    head: FrontierPosition,
    effective_watermark: u64,
    deleted_source_object_keys: &BTreeSet<Vec<u8>>,
) -> bool {
    let Ok(Some(schema)) = crate::startup::checked_projection_schema_from_bundle_bytes(
        active_bundle_bytes,
        control.identity(),
    ) else {
        return false;
    };

    // Confirm a covering replicated published source already exists in redb
    // and is not deleted by the incoming batch.
    let Ok(primary) = super::DerivedSidecarHost::begin_composite_read(ports) else {
        return false;
    };
    let budget = super::DerivedSidecarHost::source_working_budget(ports);
    let Ok(Some((_root, object))) =
        read_selected_source(primary.deref(), control.identity(), budget)
    else {
        return false;
    };
    let locator = object.descriptor().reference().locator();
    let obj_key = source_object_key(locator);
    let applied_through = object.descriptor().applied_through();
    drop(primary);
    if deleted_source_object_keys.contains(obj_key.as_slice())
        || (effective_watermark > 0 && applied_through.get() < effective_watermark)
    {
        return false;
    }

    // Step 1: Allocate a fresh rebuild candidate in `<db>.derived`.
    let allocated = match super::transition_projection_control_on(
        ports,
        ProjectionControlOperation::AllocateRebuild {
            expected: control.clone(),
        },
    ) {
        Ok(ProjectionControlResult::Updated(updated)) => updated,
        _ => return false,
    };

    // Step 2: Seed the candidate from the covering replicated source.
    let seeded =
        match super::seed_candidate_from_authoritative_source_on(ports, &schema, &allocated) {
            Ok(ProjectionSeedResult::Seeded {
                control: updated, ..
            }) => updated,
            _ => return false,
        };
    follower_prune_edge("follower-rollover-seeded");

    // Step 3: If the seeded candidate already reaches `head`, promote it
    // atomically before the prune commits so queries stay `Ready` with zero gap.
    // Otherwise return `false` so the caller falls back to D20 discard before
    // the prune/GC frame commits, never leaving an uncovered `published`
    // generation active across the closure-breaking commit (`ADR-0324` D19/D20,
    // `ADR-0392` D11).
    if seeded
        .candidate()
        .is_some_and(|candidate| candidate.frontier() == head)
    {
        match super::transition_projection_control_on(
            ports,
            ProjectionControlOperation::PublishCandidate { expected: seeded },
        ) {
            Ok(ProjectionControlResult::Updated(_)) => {
                follower_prune_edge("follower-rollover-promoted");
                let _ = super::collect_retired_projection_generations_on(ports, control.identity());
                return true;
            }
            _ => return false,
        }
    }

    false
}

fn read_active_bundle_bytes(primary: &RedbReadAccess) -> Result<Option<Vec<u8>>, StorageError> {
    let active = primary
        .open_table(CATALOG_ACTIVE)
        .map_err(|_| super::corrupt())?;
    let Some(raw_active) = active
        .get(CATALOG_ACTIVE_KEY.as_slice())
        .map_err(|_| super::corrupt())?
    else {
        return Ok(None);
    };
    let pointer = decode_active_catalog_pointer_v1(raw_active.value())?
        .into_parts()
        .0;
    drop(raw_active);
    drop(active);
    let bundles = primary
        .open_table(CONTRACT_BUNDLES)
        .map_err(|_| super::corrupt())?;
    let key = encode_contract_bundle_key(pointer.lineage(), pointer.contract_version())
        .map_err(|_| super::corrupt())?;
    let Some(raw_bundle) = bundles.get(key.as_slice()).map_err(|_| super::corrupt())? else {
        return Ok(None);
    };
    let bundle = decode_contract_bundle_v1(raw_bundle.value())?
        .into_parts()
        .0;
    Ok(Some(bundle.canonical_bytes().to_vec()))
}

pub(crate) fn follower_prune_edge(_edge: &str) {
    #[cfg(feature = "test-fixtures")]
    if std::env::var("RIFFDB_FOLLOWER_PRUNE_EDGE").ok().as_deref() == Some(_edge) {
        std::process::exit(93);
    }
}
