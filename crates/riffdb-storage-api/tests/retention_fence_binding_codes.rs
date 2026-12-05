#![forbid(unsafe_code)]

//! Pins the operator-facing code of every retention fencing input.
// req: AFC-009

use std::collections::BTreeSet;

use riffdb_storage_api::RetentionFenceBinding;

const BINDINGS: [RetentionFenceBinding; 9] = [
    RetentionFenceBinding::DurableApplicationHead,
    RetentionFenceBinding::ProjectionDurableFrontier,
    RetentionFenceBinding::OperatorHold,
    RetentionFenceBinding::UndeliveredOutboxLowWater,
    RetentionFenceBinding::StagedMigrationFrozenFrontier,
    RetentionFenceBinding::ConsumerLowWater,
    RetentionFenceBinding::FollowerLowWater,
    RetentionFenceBinding::SourcePrefixClosure,
    RetentionFenceBinding::Unbounded,
];

/// The published code of each binding. The exhaustive match makes a new
/// binding fail to compile here until its code is pinned.
const fn pinned(binding: RetentionFenceBinding) -> &'static str {
    match binding {
        RetentionFenceBinding::DurableApplicationHead => "durable_application_head",
        RetentionFenceBinding::ProjectionDurableFrontier => "projection_durable_frontier",
        RetentionFenceBinding::OperatorHold => "operator_hold",
        RetentionFenceBinding::UndeliveredOutboxLowWater => "undelivered_outbox",
        RetentionFenceBinding::StagedMigrationFrozenFrontier => "staged_migration",
        RetentionFenceBinding::ConsumerLowWater => "consumer_low_water",
        RetentionFenceBinding::FollowerLowWater => "follower_low_water",
        RetentionFenceBinding::SourcePrefixClosure => "source_prefix_closure",
        RetentionFenceBinding::Unbounded => "unbounded",
    }
}

#[test]
fn every_retention_fence_binding_code_is_pinned_and_distinct() {
    let mut codes = BTreeSet::new();
    for binding in BINDINGS {
        assert_eq!(binding.as_str(), pinned(binding), "{binding:?}");
        assert!(
            binding
                .as_str()
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte == b'_'),
            "{binding:?} code is not snake_case"
        );
        assert!(
            codes.insert(binding.as_str()),
            "{binding:?} code is not distinct"
        );
    }
}
