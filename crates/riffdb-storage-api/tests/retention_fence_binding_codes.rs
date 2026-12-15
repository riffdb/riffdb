#![forbid(unsafe_code)]

//! Pins the operator-facing code of every retention fencing input.

use std::collections::BTreeSet;

use riffdb_storage_api::RetentionFenceBinding;

const BINDINGS: [RetentionFenceBinding; 10] = [
    RetentionFenceBinding::DurableApplicationHead,
    RetentionFenceBinding::ProjectionDurableFrontier,
    RetentionFenceBinding::OperatorHold,
    RetentionFenceBinding::UndeliveredOutboxLowWater,
    RetentionFenceBinding::StagedMigrationFrozenFrontier,
    RetentionFenceBinding::ConsumerLowWater,
    RetentionFenceBinding::FollowerLowWater,
    RetentionFenceBinding::SourcePrefixClosure,
    RetentionFenceBinding::ProjectionSourceClosure,
    RetentionFenceBinding::Unbounded,
];

/// The published code of each binding. The exhaustive match makes a new
/// binding fail to compile here until its code is pinned.
const fn pinned(binding: RetentionFenceBinding) -> &'static str {
    match binding {
        RetentionFenceBinding::DurableApplicationHead => "DurableApplicationHead",
        RetentionFenceBinding::ProjectionDurableFrontier => "ProjectionDurableFrontier",
        RetentionFenceBinding::OperatorHold => "OperatorHold",
        RetentionFenceBinding::UndeliveredOutboxLowWater => "UndeliveredOutboxLowWater",
        RetentionFenceBinding::StagedMigrationFrozenFrontier => "StagedMigrationFrozenFrontier",
        RetentionFenceBinding::ConsumerLowWater => "ConsumerLowWater",
        RetentionFenceBinding::FollowerLowWater => "FollowerLowWater",
        RetentionFenceBinding::SourcePrefixClosure => "SourcePrefixClosure",
        RetentionFenceBinding::ProjectionSourceClosure => "ProjectionSourceClosure",
        RetentionFenceBinding::Unbounded => "Unbounded",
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
                .all(|byte| byte.is_ascii_alphabetic()),
            "{binding:?} code is not alphabetic"
        );
        assert!(
            codes.insert(binding.as_str()),
            "{binding:?} code is not distinct"
        );
    }
}
