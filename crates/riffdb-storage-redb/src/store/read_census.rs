//! Bounded read-work observations; no row values leave storage.
use super::*;

impl SharedRedb {
    pub(crate) fn observe_indexed_selection(&self, entries: usize) {
        if let Some(controller) = &self.test_controller {
            controller.observe_indexed_selection(entries);
        }
    }
}

impl RedbWriteAccess {
    pub(crate) fn observe_indexed_selection(&self, entries: usize) {
        self.shared.observe_indexed_selection(entries);
    }
}
