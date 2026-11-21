//! Private catalog ownership is exhaustive and follows actual shared roots.
use super::*;

riffdb_types::inspect_owned_capacity_struct_v1!(ValidatedContractBundleInner {
    owned: [
        bundle,
        enum_variant_names,
        index_layout_epochs,
        unique_index_ids
    ],
    inline: [],
    lifecycle: lifecycle
});
riffdb_types::inspect_owned_capacity_tuple_v1!(
    ValidatedContractBundle,
    riffdb_types::OwnedCapacitySharedV1<ValidatedContractBundleInner>
);
riffdb_types::inspect_owned_capacity_struct_v1!(ActiveCommandPlanMap {
    owned: [plans],
    inline: [],
    lifecycle: lifecycle
});
riffdb_types::inspect_owned_capacity_struct_v1!(ServingCommandShimMap {
    owned: [shims],
    inline: [],
    lifecycle: lifecycle
});
riffdb_types::inspect_owned_capacity_struct_v1!(ActiveCatalogPublished {
    owned: [pointer, bundle, lineage_proof, active_plans, serving_shims],
    inline: [serving_floor_ordinal],
    lifecycle: lifecycle
});
riffdb_types::inspect_owned_capacity_struct_v1!(ActiveCatalogSnapshot {
    owned: [published],
    inline: []
});
riffdb_types::inspect_owned_capacity_struct_v1!(ResolvedExecutablePlan {
    owned: [reference, plan, bundle, lineage_proof, forward_shim],
    inline: [executing_ordinal]
});
