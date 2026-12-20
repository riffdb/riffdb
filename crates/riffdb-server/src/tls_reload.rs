//! Bounded TLS generation draining with graceful HTTP/2 `GOAWAY` retirement (`NET-007`).
//!
//! When a direct-TLS listener atomically reloads its certificate chain, private
//! key, client CA, or CRL snapshot, predecessor connections must retire within
//! `bounds.drain_timeout()`. Running each TLS generation inside its own
//! `tonic::transport::server::Router::serve_with_incoming_shutdown` task lets
//! rotation close the predecessor generation's incoming stream immediately,
//! causing hyper/h2 to send an RFC 9113 two-phase HTTP/2 `GOAWAY` so active
//! clients finish in-flight RPCs cleanly and transparently open new connections
//! on the successor TLS generation without mid-request connection aborts.
//! `GenerationDrainedConnection` remains on every connection as the hard
//! fail-closed upper bound if a peer fails to close within `drain_timeout`.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::stream::{FuturesUnordered, Stream, StreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::futures::OwnedNotified;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::transport::server::Connected;

const GENERATION_CHANNEL_CAPACITY: usize = 64;

pub(crate) struct TlsReloadSignal {
    generation: AtomicU64,
    changed: Arc<Notify>,
}

impl TlsReloadSignal {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            generation: AtomicU64::new(0),
            changed: Arc::new(Notify::new()),
        })
    }

    pub(crate) fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(crate) fn publish_successor(&self) -> u64 {
        let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        self.changed.notify_waiters();
        generation
    }

    fn notified_owned(&self) -> OwnedNotified {
        Arc::clone(&self.changed).notified_owned()
    }
}

pub(crate) struct GenerationDrainedConnection<IO> {
    io: IO,
    accepted_generation: u64,
    signal: Arc<TlsReloadSignal>,
    changed: Pin<Box<OwnedNotified>>,
    drain_timeout: Duration,
    drain: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<IO> GenerationDrainedConnection<IO> {
    pub(crate) fn new(
        io: IO,
        accepted_generation: u64,
        signal: Arc<TlsReloadSignal>,
        drain_timeout: Duration,
    ) -> Self {
        let changed = Box::pin(signal.notified_owned());
        Self {
            io,
            accepted_generation,
            signal,
            changed,
            drain_timeout,
            drain: None,
        }
    }

    pub(crate) const fn accepted_generation(&self) -> u64 {
        self.accepted_generation
    }

    pub(crate) fn inner_ref(&self) -> &IO {
        &self.io
    }

    fn check_rotation(&mut self, context: &mut Context<'_>) -> io::Result<()> {
        if self.drain.is_none() {
            // Register the notification before the second generation read. This
            // closes the race where publication occurs between observing the
            // generation and parking the connection task.
            if self.changed.as_mut().poll(context).is_ready() {
                self.changed = Box::pin(self.signal.notified_owned());
            }
            if self.signal.current_generation() != self.accepted_generation {
                self.drain = Some(Box::pin(tokio::time::sleep(self.drain_timeout)));
            }
        }
        if self
            .drain
            .as_mut()
            .is_some_and(|drain| drain.as_mut().poll(context).is_ready())
        {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "TLS identity rotation drain limit elapsed",
            ));
        }
        Ok(())
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for GenerationDrainedConnection<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_read(context, buffer)
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for GenerationDrainedConnection<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_write(context, buffer)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Result<(), io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_shutdown(context)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        if let Err(error) = self.check_rotation(context) {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut self.io).poll_write_vectored(context, buffers)
    }
}

struct GenerationIncoming<IO> {
    rx: mpsc::Receiver<Result<IO, io::Error>>,
}

impl<IO> Stream for GenerationIncoming<IO> {
    type Item = Result<IO, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(context)
    }
}

type GenerationSender<IO> = mpsc::Sender<Result<GenerationDrainedConnection<IO>, io::Error>>;
type GenerationHandle = JoinHandle<Result<(), tonic::transport::Error>>;

struct ActiveGeneration<IO> {
    generation: u64,
    tx: GenerationSender<IO>,
}

fn spawn_generation<IO, F>(
    make_router: &F,
    capacity: usize,
) -> (GenerationSender<IO>, GenerationHandle)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    GenerationDrainedConnection<IO>: Connected,
    F: Fn() -> tonic::transport::server::Router,
{
    let (tx, rx) = mpsc::channel(capacity);
    let router = make_router();
    // Passing a pending shutdown signal enables tonic's graceful-drain path so
    // dropping `tx` (closing `GenerationIncoming`) drains every buffered
    // connection, breaks the accept loop, and triggers `conn.graceful_shutdown()`
    // (RFC 9113 two-phase HTTP/2 GOAWAY) across all connections in this generation.
    let handle = tokio::spawn(async move {
        router
            .serve_with_incoming_shutdown(GenerationIncoming { rx }, std::future::pending::<()>())
            .await
    });
    (tx, handle)
}

pub(crate) async fn serve_reloading_tls_generations<I, IO, F>(
    mut incoming: I,
    signal: Arc<TlsReloadSignal>,
    make_router: F,
    mut shutdown: oneshot::Receiver<()>,
) -> Result<(), tonic::transport::Error>
where
    I: Stream<Item = Result<GenerationDrainedConnection<IO>, io::Error>> + Unpin,
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    GenerationDrainedConnection<IO>: Connected,
    F: Fn() -> tonic::transport::server::Router,
{
    let mut active: Option<ActiveGeneration<IO>> = None;
    let mut draining: FuturesUnordered<JoinHandle<Result<(), tonic::transport::Error>>> =
        FuturesUnordered::new();

    loop {
        let notified = signal.notified_owned();
        if active
            .as_ref()
            .is_some_and(|current| signal.current_generation() > current.generation)
        {
            // Dropping `tx` closes the predecessor generation's incoming stream,
            // prompting tonic to send HTTP/2 GOAWAY to every predecessor connection
            // immediately while keeping in-flight RPCs intact until they complete
            // or hit `GenerationDrainedConnection`'s hard `drain_timeout`.
            active = None;
        }

        tokio::select! {
            _ = &mut shutdown => {
                break;
            }
            () = notified => {
                // Re-check `signal.current_generation()` at the top of the loop.
            }
            Some(_) = draining.next(), if !draining.is_empty() => {
                // Reap completed generation tasks as their connections finish draining.
            }
            item = incoming.next() => {
                match item {
                    Some(Ok(connection)) => {
                        let conn_generation = connection.accepted_generation();
                        let current_generation = signal.current_generation();
                        if conn_generation < current_generation {
                            // A handshake started before rotation and completed after it:
                            // hand it to a one-shot draining generation so any initial
                            // stream finishes and receives HTTP/2 GOAWAY immediately.
                            let (tx, handle) = spawn_generation(&make_router, 1);
                            draining.push(handle);
                            let _ = tx.send(Ok(connection)).await;
                            drop(tx);
                            continue;
                        }
                        if active
                            .as_ref()
                            .is_none_or(|current| current.generation < conn_generation)
                        {
                            drop(active.take());
                            let (tx, handle) =
                                spawn_generation(&make_router, GENERATION_CHANNEL_CAPACITY);
                            draining.push(handle);
                            active = Some(ActiveGeneration {
                                generation: conn_generation,
                                tx,
                            });
                        }
                        if let Some(current) = active.as_ref() {
                            let _ = current.tx.send(Ok(connection)).await;
                        }
                    }
                    Some(Err(_)) => {}
                    None => break,
                }
            }
        }
    }

    // Stop accepting new TCP connections before draining active/predecessor generations.
    drop(incoming);
    drop(active);

    let mut first_error = None;
    while let Some(joined) = draining.next().await {
        if let Ok(Err(error)) = joined
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    Ok(())
}
