//! Process-local authoritative source object and generation closure pins (ADR-0324 D18).
//!
//! These pins protect active source objects from D10 collection and active
//! generation tails from retention pruning while operations (incremental
//! evaluation, seeding, D14 validation, queries) are in flight. They never grant
//! authority on their own.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use riffdb_types::ProjectionSourceLocatorV1;

#[derive(Default)]
struct PinState {
    object_refs: BTreeMap<ProjectionSourceLocatorV1, usize>,
    next_generation_token: u64,
    generation_tails: BTreeMap<u64, (u64, u64)>, // token -> (incarnation, base_through)
}

/// Shared process-local registry of active source-object and generation-tail pins.
#[derive(Clone, Default)]
pub(crate) struct SourcePins {
    state: Arc<Mutex<PinState>>,
}

impl SourcePins {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Pins a source object locator against D10 collection until dropped.
    pub(crate) fn pin_source_object(&self, locator: ProjectionSourceLocatorV1) -> SourceObjectPin {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let count = state.object_refs.entry(locator).or_insert(0);
        *count = count.saturating_add(1);
        SourceObjectPin {
            pins: self.clone(),
            locator,
        }
    }

    /// Returns whether any in-process operation currently pins `locator`.
    #[cfg(any(test, feature = "projection-source-driver"))]
    pub(crate) fn is_object_pinned(&self, locator: ProjectionSourceLocatorV1) -> bool {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.object_refs.get(&locator).copied().unwrap_or(0) > 0
    }

    /// Pins a generation's complete base-and-tail closure: pins its optional
    /// authoritative source object against D10 collection AND prevents retention
    /// from pruning past `base_through` in `incarnation` until dropped.
    pub(crate) fn pin_generation_closure(
        &self,
        incarnation: u64,
        base_through: u64,
        locator: Option<ProjectionSourceLocatorV1>,
    ) -> GenerationClosurePin {
        let object_pin = locator.map(|loc| self.pin_source_object(loc));
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.next_generation_token = state.next_generation_token.wrapping_add(1);
        let token = state.next_generation_token;
        state
            .generation_tails
            .insert(token, (incarnation, base_through));
        GenerationClosurePin {
            pins: self.clone(),
            token,
            _object_pin: object_pin,
        }
    }

    /// Minimum pinned `base_through` among all active generation-closure pins
    /// in `incarnation`, or `None` if no generation pin is active.
    pub(crate) fn min_generation_tail_floor(&self, incarnation: u64) -> Option<u64> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state
            .generation_tails
            .values()
            .filter(|(pin_inc, _)| *pin_inc == incarnation)
            .map(|(_, floor)| *floor)
            .min()
    }
}

/// RAII pin protecting one authoritative source object locator from D10 collection.
pub(crate) struct SourceObjectPin {
    pins: SourcePins,
    locator: ProjectionSourceLocatorV1,
}

impl Drop for SourceObjectPin {
    fn drop(&mut self) {
        let mut state = self
            .pins
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = state.object_refs.get_mut(&self.locator) {
            if *count <= 1 {
                state.object_refs.remove(&self.locator);
            } else {
                *count -= 1;
            }
        }
    }
}

/// RAII pin protecting a live/captured generation's base object and retained tail.
pub(crate) struct GenerationClosurePin {
    pins: SourcePins,
    token: u64,
    _object_pin: Option<SourceObjectPin>,
}

impl Drop for GenerationClosurePin {
    fn drop(&mut self) {
        let mut state = self
            .pins
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.generation_tails.remove(&self.token);
    }
}
