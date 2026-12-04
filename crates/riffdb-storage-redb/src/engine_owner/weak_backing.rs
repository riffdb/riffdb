//! A genuine weak relationship, used by tests to observe engine liveness
//! without retaining it. No engine/resolver/back-reference/callable is stored.
use super::*;
use riffdb_types::{OwnedCapacitySharedV1, OwnedCapacityWeakV1};

impl<T> EngineOwner<T> {
    pub(crate) fn weak_observer<V>(
        &self,
        observed: &OwnedCapacitySharedV1<V>,
    ) -> OwnedCapacityWeakV1<V, ()> {
        observed.downgrade_with_control(OwnedCapacitySharedV1::new(()))
    }
}
