//! Online hot-reload watcher for `capability_keys` and `idempotency_keys`
//! (`ADR-0445` Decision 2).
//!
//! Keeps one shared [`ProductionDigestKeys`] instance per `(capability_path,
//! idempotency_path)` pair inside a process so every hosted database (primary,
//! follower, dynamically provisioned, or woken from hibernation) observes
//! atomic key rotations simultaneously without restarts, while failing closed
//! on malformed, world-readable, key-dropping, or cross-namespace-colliding
//! files.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use riffdb_auth::{load_digest_key_providers, try_reload_digest_key_pair};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::config::ServerConfig;
use crate::daemon::{DaemonError, TransportFileIdentity, transport_file_identity};
use crate::process_graph::ProductionDigestKeys;

const DIGEST_KEY_POLL_INTERVAL: Duration = Duration::from_millis(250);

struct DigestKeyWatchState {
    current: Option<(TransportFileIdentity, TransportFileIdentity)>,
    rejected: Option<(TransportFileIdentity, TransportFileIdentity)>,
}

/// Process-scoped RAII owner for one live `(capability_keys, idempotency_keys)`
/// hot-reload watcher.
pub(crate) struct LiveDigestKeyWatcher {
    key: (PathBuf, PathBuf),
    keys: ProductionDigestKeys,
    state: Mutex<DigestKeyWatchState>,
    shutdown_tx: Mutex<Option<watch::Sender<bool>>>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl LiveDigestKeyWatcher {
    fn poll_once(&self) {
        let cap_path = &self.key.0;
        let idem_path = &self.key.1;
        let Ok(cap_id) = transport_file_identity(cap_path, true) else {
            return;
        };
        let Ok(idem_id) = transport_file_identity(idem_path, true) else {
            return;
        };
        let observed = (cap_id, idem_id);
        {
            let guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.current.as_ref() == Some(&observed)
                || guard.rejected.as_ref() == Some(&observed)
            {
                return;
            }
        }
        let candidate = match load_digest_key_providers(None, Some(cap_path), None, Some(idem_path))
        {
            Ok(providers) => providers,
            Err(_) => {
                tracing::warn!(
                    "digest key hot-reload rejected: failed protected file or document validation"
                );
                let mut guard = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.rejected = Some(observed);
                return;
            }
        };
        match try_reload_digest_key_pair(self.keys.capability(), self.keys.idempotency(), candidate)
        {
            Ok((cap_summary, idem_summary)) => {
                tracing::info!(
                    capability_active_key_id = cap_summary.active_key_id.get(),
                    capability_readable_keys = cap_summary.readable_key_count,
                    idempotency_active_key_id = idem_summary.active_key_id.get(),
                    idempotency_readable_keys = idem_summary.readable_key_count,
                    "digest key hot-reload applied"
                );
                let mut guard = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.current = Some(observed);
                guard.rejected = None;
            }
            Err(error) => {
                tracing::warn!(%error, "digest key hot-reload rejected");
                let mut guard = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.rejected = Some(observed);
            }
        }
    }
}

impl Drop for LiveDigestKeyWatcher {
    fn drop(&mut self) {
        if let Some(tx) = self
            .shutdown_tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = tx.send(true);
        }
        if let Some(task) = self
            .task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            task.abort();
        }
        let mut hub = LIVE_DIGEST_KEY_WATCHERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if hub
            .get(&self.key)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            hub.remove(&self.key);
        }
    }
}

type WatcherHub = HashMap<(PathBuf, PathBuf), Weak<LiveDigestKeyWatcher>>;

static LIVE_DIGEST_KEY_WATCHERS: LazyLock<Mutex<WatcherHub>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Loads or attaches to the process-wide hot-reloading [`ProductionDigestKeys`]
/// for `config`'s `capability_keys` and `idempotency_keys` paths.
pub(crate) fn load_or_attach_digest_keys(
    config: &ServerConfig,
) -> Result<ProductionDigestKeys, DaemonError> {
    let cap_path = config.capability_key_path().to_path_buf();
    let idem_path = config.idempotency_key_path().to_path_buf();
    let key = (cap_path.clone(), idem_path.clone());

    {
        let hub = LIVE_DIGEST_KEY_WATCHERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = hub.get(&key).and_then(Weak::upgrade) {
            return Ok(existing.keys.clone().with_watcher(Arc::clone(&existing)));
        }
    }

    let providers = load_digest_key_providers(None, Some(&cap_path), None, Some(&idem_path))
        .map_err(|_| DaemonError::DigestKeys)?;
    let initial_cap_id = transport_file_identity(&cap_path, true).ok();
    let initial_idem_id = transport_file_identity(&idem_path, true).ok();
    let initial = initial_cap_id.zip(initial_idem_id);

    let base_keys = ProductionDigestKeys::new(providers);
    crate::telemetry_exporter::register_digest_key_providers(
        base_keys.shared_capability(),
        base_keys.shared_idempotency(),
    );

    let mut hub = LIVE_DIGEST_KEY_WATCHERS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(existing) = hub.get(&key).and_then(Weak::upgrade) {
        return Ok(existing.keys.clone().with_watcher(Arc::clone(&existing)));
    }

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let watcher = Arc::new(LiveDigestKeyWatcher {
        key: key.clone(),
        keys: base_keys.clone(),
        state: Mutex::new(DigestKeyWatchState {
            current: initial,
            rejected: None,
        }),
        shutdown_tx: Mutex::new(Some(shutdown_tx)),
        task: Mutex::new(None),
    });

    if let Ok(runtime) = tokio::runtime::Handle::try_current() {
        let weak_watcher = Arc::downgrade(&watcher);
        let handle = runtime.spawn(async move {
            let mut interval = tokio::time::interval(DIGEST_KEY_POLL_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow_and_update() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        let Some(watcher) = weak_watcher.upgrade() else {
                            break;
                        };
                        let watcher_for_poll = Arc::clone(&watcher);
                        let _ = tokio::task::spawn_blocking(move || watcher_for_poll.poll_once()).await;
                    }
                }
            }
        });
        *watcher
            .task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(handle);
    }

    hub.insert(key, Arc::downgrade(&watcher));
    Ok(base_keys.with_watcher(watcher))
}

/// Immediately polls the active digest-key watcher (if any) for `(cap_path, idem_path)`.
pub(crate) fn poll_digest_keys_for_paths(cap_path: &Path, idem_path: &Path) {
    let key = (cap_path.to_path_buf(), idem_path.to_path_buf());
    let watcher = {
        let hub = LIVE_DIGEST_KEY_WATCHERS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        hub.get(&key).and_then(Weak::upgrade)
    };
    if let Some(watcher) = watcher {
        watcher.poll_once();
    }
}
