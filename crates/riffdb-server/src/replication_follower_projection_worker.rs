//! Dedicated asynchronous follower projection worker (`ADR-0392` decision 12).
//!
//! Advances active catalog projections inside the follower's `<db>.derived`
//! sidecar using [`RedbFollowerProjectionPorts`], completely decoupled from
//! replication frame acknowledgement and `Custody<RedbFollowerApplier>`.
//! On generation swap (`ADR-0380` decision 10), the receiver stops this worker,
//! replays the successor synchronously before acknowledging `C`, and spawns a
//! fresh worker bound to the successor's ports.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use riffdb_storage_redb::RedbFollowerProjectionPorts;

use crate::replication_bootstrap::projection_tail::{
    FollowerProjectionTail, ProjectionTailChanges,
};

use super::reads::ProjectionRefreshPublisher;

struct WakeState {
    wake_generation: u64,
    completed_generation: u64,
    catalog_changed: bool,
    stop: bool,
}

pub(super) struct FollowerProjectionWorker {
    control: Arc<(Mutex<WakeState>, Condvar)>,
    stop_flag: Arc<AtomicBool>,
    join: Option<JoinHandle<()>>,
}

impl FollowerProjectionWorker {
    pub(super) fn spawn(
        mut ports: RedbFollowerProjectionPorts,
        publisher: ProjectionRefreshPublisher,
    ) -> Self {
        let control = Arc::new((
            Mutex::new(WakeState {
                wake_generation: 0,
                completed_generation: 0,
                catalog_changed: false,
                stop: false,
            }),
            Condvar::new(),
        ));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let thread_control = Arc::clone(&control);
        let thread_stop = Arc::clone(&stop_flag);
        let join = thread::Builder::new()
            .name("riffdb-follower-projection".to_owned())
            .spawn(move || {
                let mut tail = FollowerProjectionTail::default();
                let mut last_seen = 0_u64;
                let mut retry_pending = false;
                #[expect(
                    clippy::mutable_key_type,
                    reason = "ProjectionIdentity orders by immutable lineage, projection ID, and plan hash."
                )]
                let mut pending_publish = std::collections::BTreeSet::new();
                loop {
                    let (target_gen, catalog_changed) = {
                        let (lock, cvar) = &*thread_control;
                        let Ok(mut state) = lock.lock() else {
                            return;
                        };
                        while !state.stop
                            && !retry_pending
                            && pending_publish.is_empty()
                            && state.wake_generation == last_seen
                        {
                            let Ok(next) = cvar.wait_timeout(state, Duration::from_millis(50))
                            else {
                                return;
                            };
                            state = next.0;
                            if state.stop {
                                return;
                            }
                        }
                        if state.stop {
                            return;
                        }
                        let target = state.wake_generation;
                        let cat = std::mem::take(&mut state.catalog_changed) || retry_pending;
                        (target, cat)
                    };

                    #[cfg(feature = "test-fixtures")]
                    stall_follower_projection_replay_if_requested(&thread_stop);
                    if thread_stop.load(Ordering::Acquire) {
                        return;
                    }

                    let changes = if catalog_changed {
                        ProjectionTailChanges::catalog_changed()
                    } else {
                        ProjectionTailChanges::unchanged()
                    };
                    match tail.replay_ports(&mut ports, changes, &thread_stop) {
                        Ok(changed) => {
                            retry_pending = false;
                            pending_publish.extend(changed);
                            if !pending_publish.is_empty() {
                                let identities: Vec<_> = pending_publish.iter().cloned().collect();
                                match tail
                                    .capture_read_view_from_ports(&ports)
                                    .and_then(|view| {
                                        publisher.publish_projection_refresh(view, &identities)
                                    }) {
                                    Ok(true) => pending_publish.clear(),
                                    Ok(false) => {
                                        // Receiver moved authoritative history concurrently or
                                        // has not published yet; retain `pending_publish` and
                                        // retry on the next pass without busy-spinning.
                                        if !thread_stop.load(Ordering::Acquire) {
                                            let (lock, cvar) = &*thread_control;
                                            if let Ok(state) = lock.lock()
                                                && !state.stop
                                                && state.wake_generation == target_gen
                                            {
                                                let _ = cvar.wait_timeout(
                                                    state,
                                                    Duration::from_millis(10),
                                                );
                                            }
                                        }
                                    }
                                    Err(_) => {
                                        retry_pending = true;
                                    }
                                }
                            }
                        }
                        Err(error) => {
                            // Never panic or stall the replication stream: on
                            // transient `Unavailable` (including transition
                            // bounds under continuous writes), keep already-
                            // validated generation state and retry promptly;
                            // reset cached state only on non-transient errors.
                            if error.kind() == riffdb_storage_api::StorageErrorKind::Unavailable {
                                tail.recover_transient_failure();
                            } else {
                                tail = FollowerProjectionTail::default();
                            }
                            retry_pending = true;
                            if !thread_stop.load(Ordering::Acquire) {
                                thread::sleep(Duration::from_millis(25));
                            }
                        }
                    }

                    last_seen = target_gen;
                    let (lock, cvar) = &*thread_control;
                    if let Ok(mut state) = lock.lock() {
                        state.completed_generation = target_gen;
                        cvar.notify_all();
                    }
                }
            })
            .ok();
        Self {
            control,
            stop_flag,
            join,
        }
    }

    /// Signals the worker to catch up projections against the latest
    /// materialized authoritative state. Non-blocking; never delays ack.
    pub(super) fn wake(&self, catalog_changed: bool) {
        let (lock, cvar) = &*self.control;
        if let Ok(mut state) = lock.lock() {
            state.wake_generation = state.wake_generation.saturating_add(1);
            state.catalog_changed |= catalog_changed;
            cvar.notify_all();
        }
    }

    /// Signals the worker thread to exit without blocking on join.
    fn signal_stop(&self) {
        self.stop_flag.store(true, Ordering::Release);
        let (lock, cvar) = &*self.control;
        if let Ok(mut state) = lock.lock() {
            state.stop = true;
            cvar.notify_all();
        }
    }

    /// Stops and joins the worker thread synchronously, releasing its
    /// `Arc<SharedRedb>`. Used by `Drop` and non-async cleanup.
    pub(super) fn stop_and_join(&mut self) {
        self.signal_stop();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }

    /// Stops and joins the worker thread without blocking the Tokio async
    /// executor, releasing its `Arc<SharedRedb>` before generation swaps or
    /// applier close.
    pub(super) async fn stop_async(mut self) {
        self.signal_stop();
        if let Some(join) = self.join.take() {
            let _ = tokio::task::spawn_blocking(move || {
                let _ = join.join();
            })
            .await;
        }
    }

    /// Test-only helper: waits for all queued projection catch-up wakes to finish.
    #[cfg(test)]
    pub(super) fn wait_idle(&self) {
        let (lock, cvar) = &*self.control;
        let Ok(mut state) = lock.lock() else {
            return;
        };
        let target = state.wake_generation;
        while !state.stop && state.completed_generation < target {
            let Ok(next) = cvar.wait(state) else {
                return;
            };
            state = next;
        }
    }
}

impl Drop for FollowerProjectionWorker {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

#[cfg(feature = "test-fixtures")]
fn stall_follower_projection_replay_if_requested(stop: &AtomicBool) {
    let Ok(path) = std::env::var("RIFFDB_TEST_STALL_FOLLOWER_PROJECTION_REPLAY_FILE") else {
        return;
    };
    if path.is_empty() {
        return;
    }
    let marker = std::path::Path::new(&path);
    while marker.exists() && !stop.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(10));
    }
}
