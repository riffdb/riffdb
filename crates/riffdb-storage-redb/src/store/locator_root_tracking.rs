//! Weak read-root tracking, bounded by `MAX_EXTENT_READ_ROOTS` entries.
use crate::checkpoint_root::TrackedRootWeak;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};

use super::extent_reclamation;

/// Entries one cleanup pass visits, so a pass costs at most this many checks.
pub(crate) const ROOT_CLEANUP_QUOTA: usize = 256;

pub(crate) struct RootTracking {
    roots: Mutex<TrackedRoots>,
}

impl RootTracking {
    pub(super) fn new() -> Arc<Self> {
        // The whole bounded slot vector is allocated once, up front.
        Arc::new(Self {
            roots: Mutex::new(TrackedRoots {
                entries: Vec::with_capacity(extent_reclamation::MAX_EXTENT_READ_ROOTS),
                cursor: 0,
            }),
        })
    }
}

impl Deref for RootTracking {
    type Target = Mutex<TrackedRoots>;
    fn deref(&self) -> &Self::Target {
        &self.roots
    }
}

/// One bounded cleanup cursor. Its inherent retain shadows Vec::retain, so
/// every existing tracking cleanup visits at most `ROOT_CLEANUP_QUOTA` entries.
#[derive(Default)]
pub(crate) struct TrackedRoots {
    entries: Vec<TrackedRootWeak>,
    cursor: usize,
}

impl TrackedRoots {
    #[cfg(test)]
    pub(crate) fn clear_for_tests(&mut self) {
        for _ in 0..extent_reclamation::MAX_EXTENT_READ_ROOTS / ROOT_CLEANUP_QUOTA {
            if self.entries.is_empty() {
                break;
            }
            self.retain(|_| false);
        }
    }

    pub(super) fn retain(&mut self, mut keep: impl FnMut(&TrackedRootWeak) -> bool) {
        let visits = self.entries.len().min(ROOT_CLEANUP_QUOTA);
        for _ in 0..visits {
            if self.entries.is_empty() {
                break;
            }
            self.cursor %= self.entries.len();
            if keep(&self.entries[self.cursor]) {
                self.cursor += 1;
            } else {
                self.entries.swap_remove(self.cursor);
            }
        }
        std::thread::yield_now();
    }
}

impl Deref for TrackedRoots {
    type Target = Vec<TrackedRootWeak>;
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}
impl DerefMut for TrackedRoots {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.entries
    }
}
