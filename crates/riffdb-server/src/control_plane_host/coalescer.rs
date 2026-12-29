//! Per-peer outbound `AppendBatch` heartbeat coalescer (`ADR-0444` Decision 3, `WP-1051`).
//!
//! When a node hosts two or more Raft-enabled databases sharing a cluster
//! listener, concurrent `Append` RPCs targeting the same peer are coalesced
//! into bounded `ControlAppendBatchRequestV1` frames (`<= 64` items,
//! `<= 512 KiB`, `<= 5 ms` window). Single-database nodes bypass this module
//! completely and continue sending plain unary `Append` RPCs.
//!
//! Mixed-version safety: if a peer answers `UNIMPLEMENTED` to `AppendBatch`,
//! the coalescer remembers that peer and immediately retries every item in the
//! rejected batch via unary `Append`, dropping zero heartbeats.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use riffdb_api_grpc::{
    ControlAppendBatchItemV1, ControlAppendBatchReplyStatusV1, ControlAppendBatchRequestV1,
    ControlAppendBatchResponseV1, ControlPlaneWireClient, ControlPlaneWireError,
    ControlRpcMethodV1, MAX_CONTROL_APPEND_BATCH_BYTES_V1, MAX_CONTROL_APPEND_BATCH_ITEMS_V1,
};
use riffdb_types::DatabaseAlias;
use tokio::sync::oneshot;

use super::{ClientKey, ConnectedClients};

/// Maximum wait before flushing a partially filled peer batch (`ADR-0444` Decision 3).
pub(crate) const APPEND_BATCH_WINDOW: Duration = Duration::from_millis(5);

/// Fixed frame header bytes (`magic[4] + version[1] + kind[1] + count[2]`).
const BATCH_HEADER_BYTES: usize = 8;

/// Per-item framing overhead (`db_len[2] + payload_len[4]`).
const ITEM_OVERHEAD_BYTES: usize = 6;

/// Snapshot of coalescer activity counters.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AppendBatchStats {
    /// Total `AppendBatch` RPCs transmitted.
    pub batch_rpcs_sent: u64,
    /// Total `Append` items carried inside transmitted `AppendBatch` RPCs.
    pub batch_items_sent: u64,
    /// Total unary `Append` retries issued after a peer answered `UNIMPLEMENTED`.
    pub unary_fallback_rpcs_sent: u64,
}

/// Outcome of attempting to submit one `Append` payload to the coalescer.
pub(crate) enum CoalescedOutcome {
    /// Handled via `AppendBatch` (or immediate in-batch unary retry on `UNIMPLEMENTED`).
    Completed(Result<Vec<u8>, ControlPlaneWireError>),
    /// Bypassed (peer already known `UNIMPLEMENTED` or payload exceeds batch ceiling);
    /// caller should transmit the original payload via unary `Append`.
    FallbackUnary(Vec<u8>),
}

struct PendingAppend {
    database: DatabaseAlias,
    payload: Vec<u8>,
    timeout: Duration,
    reply: oneshot::Sender<Result<Vec<u8>, ControlPlaneWireError>>,
}

struct PeerBatchState {
    items: Vec<PendingAppend>,
    estimated_bytes: usize,
    flusher_armed: bool,
    generation: u64,
    client: Option<ControlPlaneWireClient>,
}

impl Default for PeerBatchState {
    fn default() -> Self {
        Self {
            items: Vec::new(),
            estimated_bytes: BATCH_HEADER_BYTES,
            flusher_armed: false,
            generation: 0,
            client: None,
        }
    }
}

struct PeerBatcher {
    state: Mutex<PeerBatchState>,
}

impl PeerBatcher {
    fn new() -> Self {
        Self {
            state: Mutex::new(PeerBatchState::default()),
        }
    }
}

/// Node-level per-peer `Append` coalescer owned by [`super::multi::SharedTransportPool`].
pub struct AppendBatchCoalescer {
    peers: Mutex<BTreeMap<ClientKey, Arc<PeerBatcher>>>,
    unimplemented: Mutex<BTreeSet<ClientKey>>,
    batch_rpcs_sent: AtomicU64,
    batch_items_sent: AtomicU64,
    unary_fallback_rpcs_sent: AtomicU64,
    window: Duration,
}

impl Default for AppendBatchCoalescer {
    fn default() -> Self {
        Self::with_window(APPEND_BATCH_WINDOW)
    }
}

impl AppendBatchCoalescer {
    /// Constructs a coalescer with the given flush window (production uses 5 ms).
    #[must_use]
    pub fn with_window(window: Duration) -> Self {
        Self {
            peers: Mutex::new(BTreeMap::new()),
            unimplemented: Mutex::new(BTreeSet::new()),
            batch_rpcs_sent: AtomicU64::new(0),
            batch_items_sent: AtomicU64::new(0),
            unary_fallback_rpcs_sent: AtomicU64::new(0),
            window,
        }
    }

    /// Returns cumulative counters for diagnostics and tests.
    #[must_use]
    pub fn stats(&self) -> AppendBatchStats {
        AppendBatchStats {
            batch_rpcs_sent: self.batch_rpcs_sent.load(Ordering::Relaxed),
            batch_items_sent: self.batch_items_sent.load(Ordering::Relaxed),
            unary_fallback_rpcs_sent: self.unary_fallback_rpcs_sent.load(Ordering::Relaxed),
        }
    }

    /// Whether `key` has previously returned `UNIMPLEMENTED` for `AppendBatch`.
    #[must_use]
    pub fn is_peer_unimplemented(&self, key: &ClientKey) -> bool {
        self.unimplemented
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(key)
    }

    /// Returns whether one `Append` item can fit inside an `AppendBatch` frame.
    #[must_use]
    pub fn item_fits_in_batch(database: &DatabaseAlias, payload_len: usize) -> bool {
        if payload_len == 0 {
            return false;
        }
        BATCH_HEADER_BYTES
            .checked_add(ITEM_OVERHEAD_BYTES)
            .and_then(|v| v.checked_add(database.as_str().len()))
            .and_then(|v| v.checked_add(payload_len))
            .is_some_and(|total| total <= MAX_CONTROL_APPEND_BATCH_BYTES_V1)
    }

    /// Enqueues one `Append` request targeting `key` and awaits its coalesced response.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn submit(
        self: &Arc<Self>,
        key: ClientKey,
        generation: u64,
        client: ControlPlaneWireClient,
        clients: Option<Arc<Mutex<ConnectedClients>>>,
        database: DatabaseAlias,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> CoalescedOutcome {
        if self.is_peer_unimplemented(&key) || !Self::item_fits_in_batch(&database, payload.len()) {
            return CoalescedOutcome::FallbackUnary(payload);
        }

        let item_bytes = ITEM_OVERHEAD_BYTES + database.as_str().len() + payload.len();
        let batcher = {
            let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
            // Keep peer map bounded if membership churns over long uptimes.
            if peers.len() >= 2 * riffdb_storage_api::control_store::MAX_CONTROL_MEMBERS_V1
                && !peers.contains_key(&key)
            {
                peers.retain(|_, existing| {
                    let guard = existing
                        .state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    !guard.items.is_empty() || guard.flusher_armed
                });
            }
            Arc::clone(
                peers
                    .entry(key.clone())
                    .or_insert_with(|| Arc::new(PeerBatcher::new())),
            )
        };

        let (reply_tx, reply_rx) = oneshot::channel();
        let pending = PendingAppend {
            database,
            payload,
            timeout,
            reply: reply_tx,
        };

        let mut immediate_flushes: Vec<(u64, ControlPlaneWireClient, Vec<PendingAppend>)> =
            Vec::new();
        let arm_timer: bool;

        {
            let mut state = batcher.state.lock().unwrap_or_else(PoisonError::into_inner);

            // If adding this item would overflow the current batch's byte bound,
            // flush the existing batch first so every frame stays <= 512 KiB.
            if !state.items.is_empty()
                && (state.items.len() >= MAX_CONTROL_APPEND_BATCH_ITEMS_V1
                    || state.estimated_bytes.saturating_add(item_bytes)
                        > MAX_CONTROL_APPEND_BATCH_BYTES_V1
                    || state.generation != generation)
                && let Some(prev_client) = state.client.take()
            {
                let prev_gen = state.generation;
                let drained = std::mem::take(&mut state.items);
                state.estimated_bytes = BATCH_HEADER_BYTES;
                immediate_flushes.push((prev_gen, prev_client, drained));
            }

            state.generation = generation;
            state.client = Some(client);
            state.estimated_bytes = state.estimated_bytes.saturating_add(item_bytes);
            state.items.push(pending);

            if state.items.len() >= MAX_CONTROL_APPEND_BATCH_ITEMS_V1 {
                if let Some(flush_client) = state.client.take() {
                    let flush_gen = state.generation;
                    let drained = std::mem::take(&mut state.items);
                    state.estimated_bytes = BATCH_HEADER_BYTES;
                    immediate_flushes.push((flush_gen, flush_client, drained));
                }
                arm_timer = false;
            } else if !state.flusher_armed {
                state.flusher_armed = true;
                arm_timer = true;
            } else {
                arm_timer = false;
            }
        }

        for (flush_gen, flush_client, items) in immediate_flushes {
            self.spawn_flush(key.clone(), flush_gen, flush_client, clients.clone(), items);
        }

        if arm_timer {
            let coalescer = Arc::clone(self);
            let timer_key = key.clone();
            let timer_batcher = Arc::clone(&batcher);
            let timer_clients = clients.clone();
            let window = self.window;
            tokio::spawn(async move {
                tokio::time::sleep(window).await;
                let drained = {
                    let mut state = timer_batcher
                        .state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    state.flusher_armed = false;
                    if state.items.is_empty() {
                        None
                    } else {
                        let flush_gen = state.generation;
                        let flush_client = state.client.take();
                        let items = std::mem::take(&mut state.items);
                        state.estimated_bytes = BATCH_HEADER_BYTES;
                        flush_client.map(|c| (flush_gen, c, items))
                    }
                };
                if let Some((flush_gen, flush_client, items)) = drained {
                    coalescer
                        .execute_flush(timer_key, flush_gen, flush_client, timer_clients, items)
                        .await;
                }
            });
        }

        let result = match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(ControlPlaneWireError::Unreachable),
            Err(_) => Err(ControlPlaneWireError::Timeout),
        };
        CoalescedOutcome::Completed(result)
    }

    #[cfg(feature = "test-fixtures")]
    pub(crate) async fn submit_for_test(
        self: &Arc<Self>,
        key: ClientKey,
        client: ControlPlaneWireClient,
        database: DatabaseAlias,
        payload: Vec<u8>,
        timeout: Duration,
    ) -> CoalescedOutcome {
        self.submit(key, 1, client, None, database, payload, timeout)
            .await
    }

    fn spawn_flush(
        self: &Arc<Self>,
        key: ClientKey,
        generation: u64,
        client: ControlPlaneWireClient,
        clients: Option<Arc<Mutex<ConnectedClients>>>,
        items: Vec<PendingAppend>,
    ) {
        let coalescer = Arc::clone(self);
        tokio::spawn(async move {
            coalescer
                .execute_flush(key, generation, client, clients, items)
                .await;
        });
    }

    async fn execute_flush(
        self: &Arc<Self>,
        key: ClientKey,
        generation: u64,
        client: ControlPlaneWireClient,
        clients: Option<Arc<Mutex<ConnectedClients>>>,
        items: Vec<PendingAppend>,
    ) {
        if items.is_empty() {
            return;
        }
        let batch_timeout = items
            .iter()
            .map(|item| item.timeout)
            .max()
            .unwrap_or(Duration::from_secs(1));
        let wire_items: Vec<ControlAppendBatchItemV1> = items
            .iter()
            .map(|item| ControlAppendBatchItemV1 {
                database: item.database.clone(),
                payload: item.payload.clone(),
            })
            .collect();
        let Ok(encoded) = (ControlAppendBatchRequestV1 { items: wire_items }).encode() else {
            for item in items {
                let _ = item.reply.send(Err(ControlPlaneWireError::Refused));
            }
            return;
        };

        let item_count = items.len() as u64;
        self.batch_rpcs_sent.fetch_add(1, Ordering::Relaxed);
        self.batch_items_sent
            .fetch_add(item_count, Ordering::Relaxed);

        match client.call_append_batch(encoded, batch_timeout).await {
            Ok(reply_bytes) => {
                let Ok(decoded) = ControlAppendBatchResponseV1::decode(&reply_bytes) else {
                    for item in items {
                        let _ = item.reply.send(Err(ControlPlaneWireError::Refused));
                    }
                    return;
                };
                if decoded.items.len() != items.len() {
                    for item in items {
                        let _ = item.reply.send(Err(ControlPlaneWireError::Refused));
                    }
                    return;
                }
                for (pending, reply_item) in items.into_iter().zip(decoded.items) {
                    let result = match reply_item.status {
                        ControlAppendBatchReplyStatusV1::Ok => Ok(reply_item.payload),
                        ControlAppendBatchReplyStatusV1::DatabaseUnavailable => {
                            Err(ControlPlaneWireError::Unreachable)
                        }
                        ControlAppendBatchReplyStatusV1::Timeout => {
                            Err(ControlPlaneWireError::Timeout)
                        }
                    };
                    let _ = pending.reply.send(result);
                }
            }
            Err(ControlPlaneWireError::Unimplemented) => {
                // Mixed-version peer: record permanent fallback for this peer
                // and immediately retry every item via unary Append so zero
                // heartbeats are lost (`ADR-0444` Decision 3).
                {
                    let mut unimplemented = self
                        .unimplemented
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    if unimplemented.len()
                        >= 2 * riffdb_storage_api::control_store::MAX_CONTROL_MEMBERS_V1
                    {
                        unimplemented.clear();
                    }
                    unimplemented.insert(key);
                }
                let futs = items.into_iter().map(|pending| {
                    let client = client.clone();
                    let coalescer = Arc::clone(self);
                    async move {
                        coalescer
                            .unary_fallback_rpcs_sent
                            .fetch_add(1, Ordering::Relaxed);
                        let res = client
                            .call(
                                ControlRpcMethodV1::Append,
                                pending.payload,
                                pending.database.as_str(),
                                pending.timeout,
                            )
                            .await;
                        let _ = pending.reply.send(res);
                    }
                });
                futures_util::future::join_all(futs).await;
            }
            Err(error) => {
                if !matches!(
                    error,
                    ControlPlaneWireError::Unauthenticated | ControlPlaneWireError::Refused
                ) && let Some(clients) = clients
                {
                    let mut guard = clients.lock().unwrap_or_else(PoisonError::into_inner);
                    if guard
                        .2
                        .get(&key)
                        .is_some_and(|(cached_gen, _)| *cached_gen == generation)
                    {
                        guard.2.remove(&key);
                    }
                }
                for item in items {
                    let _ = item.reply.send(Err(error));
                }
            }
        }
    }
}
