//! Lazy background construction of the in-memory outbox membership sets.
//!
//! Interim under ADR-0420's Scale test, pending the coordinator's ruling on
//! the sets' durable source: the build is history-proportional, so it never
//! runs at open or before readiness. The first caller that needs the sets
//! starts one named builder per store and keeps answering Unavailable until
//! the build converges. The builder holds only a weak store reference, and
//! close cancels and joins it.
use std::sync::Weak;
use std::thread::JoinHandle;

use super::*;

/// The store's single outbox builder slot.
#[derive(Default)]
pub(crate) struct OutboxIndexBuilder {
    closed: bool,
    running: Option<(Arc<AtomicBool>, JoinHandle<()>)>,
}

impl SharedRedb {
    /// Ready membership, or Unavailable after requesting one background build.
    pub(crate) fn ensure_transient_indexes_ready(self: &Arc<Self>) -> Result<(), StorageError> {
        {
            let state = self
                .transient_indexes
                .read()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            match &*state {
                TransientIndexState::Ready(_) => return Ok(()),
                TransientIndexState::Invalid => {
                    return Err(storage_error(StorageErrorKind::Unavailable));
                }
                TransientIndexState::Dormant
                | TransientIndexState::Requested
                | TransientIndexState::Building { .. } => {}
            }
        }
        self.request_outbox_index_build()?;
        Err(storage_error(StorageErrorKind::Unavailable))
    }

    fn request_outbox_index_build(self: &Arc<Self>) -> Result<(), StorageError> {
        let mut slot = self
            .outbox_index_builder
            .lock()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
        if slot.closed {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        if slot
            .running
            .as_ref()
            .is_some_and(|(_, handle)| !handle.is_finished())
        {
            return Ok(());
        }
        if let Some((_, finished)) = slot.running.take() {
            let _ = finished.join();
        }
        {
            let mut state = self
                .transient_indexes
                .write()
                .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))?;
            if !matches!(*state, TransientIndexState::Dormant) {
                return Ok(());
            }
            *state = TransientIndexState::Requested;
        }
        let cancel = Arc::new(AtomicBool::new(false));
        let thread_cancel = Arc::clone(&cancel);
        let store = Arc::downgrade(self);
        let spawned = std::thread::Builder::new()
            .name("riffdb-outbox-index".to_string())
            .stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)
            .spawn(move || build_outbox_indexes(&store, &thread_cancel));
        match spawned {
            Ok(handle) => {
                slot.running = Some((cancel, handle));
                Ok(())
            }
            Err(_) => {
                if let Ok(mut state) = self.transient_indexes.write()
                    && matches!(*state, TransientIndexState::Requested)
                {
                    *state = TransientIndexState::Dormant;
                }
                Err(storage_error(StorageErrorKind::Unavailable))
            }
        }
    }

    /// Test fixtures: builds the sets synchronously from the current
    /// published view, as the background builder would.
    #[cfg(test)]
    pub(crate) fn build_test_outbox_indexes(&self) -> Result<(), StorageError> {
        let _lease = if self.mutation_gate.is_held() {
            None
        } else {
            Some(self.mutation_gate.acquire()?)
        };
        let access = self.begin_composite_operational_read()?;
        let indexes = TransientIndexes::build_from_view(&access, &|| false)?;
        *self
            .transient_indexes
            .write()
            .map_err(|_| storage_error(StorageErrorKind::InvariantViolation))? =
            TransientIndexState::Ready(indexes);
        Ok(())
    }

    /// Test synchronization: joins the running builder, if any, without
    /// cancelling it.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn join_outbox_index_build_for_test(&self) {
        let running = self
            .outbox_index_builder
            .lock()
            .map(|mut slot| slot.running.take())
            .unwrap_or_else(|poisoned| poisoned.into_inner().running.take());
        if let Some((_, handle)) = running {
            let _ = handle.join();
        }
    }

    /// Test synchronization: requests the lazy build if needed and joins it.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn await_outbox_indexes_for_test(self: &Arc<Self>) -> Result<(), StorageError> {
        if self.ensure_transient_indexes_ready().is_ok() {
            return Ok(());
        }
        self.join_outbox_index_build_for_test();
        self.ensure_transient_indexes_ready()
    }

    /// Cancels and joins the outbox builder; no later request starts one.
    /// The builder never joins itself when it drops the last store handle.
    pub(crate) fn stop_outbox_index_builder(&self) {
        let running = match self.outbox_index_builder.lock() {
            Ok(mut slot) => {
                slot.closed = true;
                slot.running.take()
            }
            Err(poisoned) => {
                let mut slot = poisoned.into_inner();
                slot.closed = true;
                slot.running.take()
            }
        };
        if let Some((cancel, handle)) = running {
            cancel.store(true, Ordering::Release);
            if handle.thread().id() != std::thread::current().id() {
                let _ = handle.join();
            }
        }
    }
}

/// Captures one published view, builds from it off every lock, then applies
/// the publications buffered since the capture and installs Ready.
fn build_outbox_indexes(store: &Weak<SharedRedb>, cancel: &AtomicBool) {
    let Some((access, abandoned)) = capture_outbox_build(store) else {
        return;
    };
    let cancelled = || cancel.load(Ordering::Acquire) || abandoned.load(Ordering::Acquire);
    let built = TransientIndexes::build_from_view(&access, &cancelled);
    drop(access);
    let Some(shared) = store.upgrade() else {
        return;
    };
    let Ok(mut state) = shared.transient_indexes.write() else {
        return;
    };
    let ours = matches!(
        &*state,
        TransientIndexState::Building { abandoned: token, .. } if Arc::ptr_eq(token, &abandoned)
    );
    if !ours {
        return;
    }
    match built {
        Ok(mut indexes) => {
            let TransientIndexState::Building { deltas, .. } = std::mem::take(&mut *state) else {
                return;
            };
            for delta in deltas {
                indexes.apply_disposable_delta(delta);
            }
            *state = TransientIndexState::Ready(indexes);
        }
        Err(error)
            if matches!(
                error.kind(),
                StorageErrorKind::Unavailable | StorageErrorKind::LimitExceeded
            ) =>
        {
            *state = TransientIndexState::Dormant;
        }
        Err(_) => *state = TransientIndexState::Invalid,
    }
}

/// Under the mutation gate and the transient guard, moves Requested to
/// Building and captures the published composite view. Every publisher
/// either holds the gate or publishes its view and delta under the guard,
/// so publications after this point are exactly the buffered ones.
fn capture_outbox_build(store: &Weak<SharedRedb>) -> Option<(RedbReadAccess, Arc<AtomicBool>)> {
    let shared = store.upgrade()?;
    let reset = |shared: &SharedRedb| {
        if let Ok(mut state) = shared.transient_indexes.write()
            && matches!(*state, TransientIndexState::Requested)
        {
            *state = TransientIndexState::Dormant;
        }
    };
    let Ok(lease) = shared.mutation_gate.acquire() else {
        reset(&shared);
        return None;
    };
    let Ok(mut state) = shared.transient_indexes.write() else {
        return None;
    };
    if !matches!(*state, TransientIndexState::Requested) {
        return None;
    }
    let Ok(access) = shared.begin_composite_operational_read() else {
        *state = TransientIndexState::Dormant;
        return None;
    };
    let abandoned = Arc::new(AtomicBool::new(false));
    *state = TransientIndexState::Building {
        deltas: Vec::new(),
        abandoned: Arc::clone(&abandoned),
    };
    drop(state);
    drop(lease);
    Some((access, abandoned))
}
