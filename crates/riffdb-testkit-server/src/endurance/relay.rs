//! The per-link TCP relay (ADR-0386 decision 5).
//!
//! Every directed link of the topology is one relay: the dialing slot
//! connects to the relay's listener, and the relay connects onward to the
//! target. The orchestrator severs a link (live connections are shut down
//! and new ones refused), delays it (each chunk is released no earlier than
//! its arrival plus the delay), and heals it. A set of severed links forms a
//! non-transitive partition: `a2 -> a1` severed leaves `a2 -> a3 -> a1`
//! intact. No product protocol is changed; the relay is orchestrator-only
//! and never parses what it carries.
//!
//! Everything is bounded: at most [`MAX_CONNECTIONS`] live connections per
//! link, [`CHUNK_BYTES`] per read, and [`QUEUED_CHUNKS`] chunks queued per
//! direction, so a stalled peer applies back-pressure instead of growth.

use std::collections::BTreeMap;
use std::io::{self, Read as _, Write as _};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// The most live connections one link carries.
pub const MAX_CONNECTIONS: usize = 64;
/// The largest chunk read at once.
pub const CHUNK_BYTES: usize = 64 * 1024;
/// The most chunks queued per direction of one connection.
pub const QUEUED_CHUNKS: usize = 16;
/// The longest delay a link accepts, milliseconds.
pub const MAX_DELAY_MS: u64 = 10_000;
/// How long the onward connection may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// What one link's relay has done, for action results.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LinkCounters {
    /// Connections accepted and carried.
    pub carried: u64,
    /// Connections refused while severed or full.
    pub refused: u64,
    /// Live connections shut down by a sever.
    pub cut: u64,
}

struct Shared {
    severed: AtomicBool,
    delay_ms: AtomicU64,
    stopping: AtomicBool,
    live: Mutex<BTreeMap<u64, TcpStream>>,
    next: AtomicU64,
    carried: AtomicU64,
    refused: AtomicU64,
    cut: AtomicU64,
    workers: AtomicU32,
}

impl Shared {
    fn live(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, TcpStream>> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn shut_live(&self) -> u64 {
        let mut live = self.live();
        let count = live.len() as u64;
        for stream in live.values() {
            let _ = stream.shutdown(Shutdown::Both);
        }
        live.clear();
        count
    }
}

/// One directed link's relay.
pub struct Relay {
    listen: SocketAddr,
    shared: Arc<Shared>,
    acceptor: Option<JoinHandle<()>>,
}

impl Relay {
    /// Starts a relay listening on `listen` (port 0 picks one) that carries
    /// every accepted connection to `target`.
    ///
    /// # Errors
    ///
    /// Fails if the listener cannot bind.
    pub fn start(listen: SocketAddr, target: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(listen)?;
        let listen = listener.local_addr()?;
        let shared = Arc::new(Shared {
            severed: AtomicBool::new(false),
            delay_ms: AtomicU64::new(0),
            stopping: AtomicBool::new(false),
            live: Mutex::new(BTreeMap::new()),
            next: AtomicU64::new(0),
            carried: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            cut: AtomicU64::new(0),
            workers: AtomicU32::new(0),
        });
        let accept_shared = Arc::clone(&shared);
        let acceptor = thread::Builder::new()
            .name("endurance-relay".into())
            .spawn(move || accept_loop(&listener, target, &accept_shared))?;
        Ok(Self {
            listen,
            shared,
            acceptor: Some(acceptor),
        })
    }

    /// The address the dialing slot connects to.
    #[must_use]
    pub const fn listen(&self) -> SocketAddr {
        self.listen
    }

    /// Severs the link: live connections are shut down, new ones refused.
    /// Returns how many live connections were cut.
    pub fn sever(&self) -> u64 {
        self.shared.severed.store(true, Ordering::SeqCst);
        let cut = self.shared.shut_live();
        self.shared.cut.fetch_add(cut, Ordering::SeqCst);
        cut
    }

    /// Heals the link: new connections are carried again, undelayed.
    pub fn heal(&self) {
        self.shared.delay_ms.store(0, Ordering::SeqCst);
        self.shared.severed.store(false, Ordering::SeqCst);
    }

    /// Delays every chunk on the link by `millis`, bounded.
    ///
    /// # Errors
    ///
    /// Fails if `millis` exceeds [`MAX_DELAY_MS`].
    pub fn delay(&self, millis: u64) -> io::Result<()> {
        if millis > MAX_DELAY_MS {
            return Err(super::invalid("the relay delay exceeds its bound"));
        }
        self.shared.delay_ms.store(millis, Ordering::SeqCst);
        Ok(())
    }

    /// Whether the link is severed.
    #[must_use]
    pub fn severed(&self) -> bool {
        self.shared.severed.load(Ordering::SeqCst)
    }

    /// The link's counters.
    #[must_use]
    pub fn counters(&self) -> LinkCounters {
        LinkCounters {
            carried: self.shared.carried.load(Ordering::SeqCst),
            refused: self.shared.refused.load(Ordering::SeqCst),
            cut: self.shared.cut.load(Ordering::SeqCst),
        }
    }

    /// Live connections now.
    #[must_use]
    pub fn live_connections(&self) -> usize {
        self.shared.live().len()
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.shared.stopping.store(true, Ordering::SeqCst);
        self.shared.shut_live();
        // Wake the blocking accept with one connection of our own.
        let _ = TcpStream::connect_timeout(&self.listen, Duration::from_secs(1));
        if let Some(acceptor) = self.acceptor.take() {
            let _ = acceptor.join();
        }
    }
}

fn accept_loop(listener: &TcpListener, target: SocketAddr, shared: &Arc<Shared>) {
    for incoming in listener.incoming() {
        if shared.stopping.load(Ordering::SeqCst) {
            break;
        }
        let Ok(inbound) = incoming else {
            continue;
        };
        if shared.severed.load(Ordering::SeqCst) || shared.live().len() >= MAX_CONNECTIONS {
            shared.refused.fetch_add(1, Ordering::SeqCst);
            let _ = inbound.shutdown(Shutdown::Both);
            continue;
        }
        let Ok(outbound) = TcpStream::connect_timeout(&target, CONNECT_TIMEOUT) else {
            shared.refused.fetch_add(1, Ordering::SeqCst);
            let _ = inbound.shutdown(Shutdown::Both);
            continue;
        };
        let _ = inbound.set_nodelay(true);
        let _ = outbound.set_nodelay(true);
        if let Err(error) = carry(inbound, outbound, shared) {
            let _ = error;
            shared.refused.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Registers both halves of one connection and starts its two directions.
fn carry(inbound: TcpStream, outbound: TcpStream, shared: &Arc<Shared>) -> io::Result<()> {
    let id = shared.next.fetch_add(2, Ordering::SeqCst);
    {
        let mut live = shared.live();
        // A sever between accept and here must still cut this connection.
        if shared.severed.load(Ordering::SeqCst) {
            let _ = inbound.shutdown(Shutdown::Both);
            let _ = outbound.shutdown(Shutdown::Both);
            return Ok(());
        }
        live.insert(id, inbound.try_clone()?);
        live.insert(id + 1, outbound.try_clone()?);
    }
    shared.carried.fetch_add(1, Ordering::SeqCst);
    for (from, to) in [
        (inbound.try_clone()?, outbound.try_clone()?),
        (outbound, inbound),
    ] {
        let shared = Arc::clone(shared);
        shared.workers.fetch_add(1, Ordering::SeqCst);
        thread::Builder::new()
            .name("endurance-relay-copy".into())
            .spawn(move || {
                direction(from, to, &shared);
                let mut live = shared.live();
                live.remove(&id);
                live.remove(&(id + 1));
                drop(live);
                shared.workers.fetch_sub(1, Ordering::SeqCst);
            })?;
    }
    Ok(())
}

/// Copies one direction through a bounded queue whose writer releases each
/// chunk at its arrival plus the link's delay.
fn direction(mut from: TcpStream, to: TcpStream, shared: &Arc<Shared>) {
    let (sender, receiver): (SyncSender<(Instant, Vec<u8>)>, Receiver<_>) =
        mpsc::sync_channel(QUEUED_CHUNKS);
    let writer_shared = Arc::clone(shared);
    let writer = thread::Builder::new()
        .name("endurance-relay-write".into())
        .spawn(move || release(to, &receiver, &writer_shared));
    let Ok(writer) = writer else {
        let _ = from.shutdown(Shutdown::Both);
        return;
    };
    let mut buffer = vec![0_u8; CHUNK_BYTES];
    loop {
        let read = match from.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        let delay = Duration::from_millis(shared.delay_ms.load(Ordering::SeqCst));
        if sender
            .send((Instant::now() + delay, buffer[..read].to_vec()))
            .is_err()
        {
            break;
        }
    }
    drop(sender);
    let _ = writer.join();
    let _ = from.shutdown(Shutdown::Both);
}

fn release(mut to: TcpStream, receiver: &Receiver<(Instant, Vec<u8>)>, shared: &Arc<Shared>) {
    while let Ok((due, chunk)) = receiver.recv() {
        // The delay is the injected fault itself, not synchronisation.
        let now = Instant::now();
        if due > now {
            thread::sleep(due - now);
        }
        if shared.severed.load(Ordering::SeqCst) || to.write_all(&chunk).is_err() {
            break;
        }
    }
    let _ = to.shutdown(Shutdown::Write);
}

/// Every link's relay, by link identifier.
#[derive(Default)]
pub struct Relays {
    links: BTreeMap<String, Relay>,
}

impl Relays {
    /// Adds one link's relay.
    ///
    /// # Errors
    ///
    /// Fails if the link exists or the relay cannot start.
    pub fn add(&mut self, link: &str, target: SocketAddr) -> io::Result<SocketAddr> {
        if self.links.contains_key(link) || self.links.len() >= super::topology::MAX_LINKS {
            return Err(super::invalid("the link exists or the relay set is full"));
        }
        let relay = Relay::start(SocketAddr::from(([127, 0, 0, 1], 0)), target)?;
        let listen = relay.listen();
        self.links.insert(link.to_owned(), relay);
        Ok(listen)
    }

    /// One link's relay.
    ///
    /// # Errors
    ///
    /// Fails if the link has no relay.
    pub fn link(&self, link: &str) -> io::Result<&Relay> {
        self.links
            .get(link)
            .ok_or_else(|| super::invalid("the action names a link without a relay"))
    }

    /// Severs every link of a partition and returns the connections cut.
    ///
    /// # Errors
    ///
    /// Fails, severing nothing, if a link has no relay.
    pub fn partition(&self, links: &[&str]) -> io::Result<u64> {
        for link in links {
            self.link(link)?;
        }
        let mut cut = 0;
        for link in links {
            cut += self.link(link)?.sever();
        }
        Ok(cut)
    }

    /// Heals every link.
    pub fn heal_all(&self) {
        for relay in self.links.values() {
            relay.heal();
        }
    }

    /// Every link's counters.
    #[must_use]
    pub fn counters(&self) -> BTreeMap<String, LinkCounters> {
        self.links
            .iter()
            .map(|(link, relay)| (link.clone(), relay.counters()))
            .collect()
    }
}
