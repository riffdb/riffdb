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

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read as _, Write as _};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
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
    /// Adds one link's relay bound to loopback (`127.0.0.1`).
    ///
    /// # Errors
    ///
    /// Fails if the link exists or the relay cannot start.
    pub fn add(&mut self, link: &str, target: SocketAddr) -> io::Result<SocketAddr> {
        self.add_on(link, IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), target)
    }

    /// Adds one link's relay bound to `bind_ip` (port `0` selects an ephemeral
    /// port) and forwarding to `target`.
    ///
    /// # Errors
    ///
    /// Fails if the link exists or the relay cannot start.
    pub fn add_on(
        &mut self,
        link: &str,
        bind_ip: IpAddr,
        target: SocketAddr,
    ) -> io::Result<SocketAddr> {
        if self.links.contains_key(link) || self.links.len() >= super::topology::MAX_LINKS {
            return Err(super::invalid("the link exists or the relay set is full"));
        }
        let relay = Relay::start(SocketAddr::new(bind_ip, 0), target)?;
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

/// Live connection half tracked by a peer-filtered relay.
struct PeerConnection {
    from_node: Option<u64>,
    stream: TcpStream,
}

struct PeerShared {
    listen: SocketAddr,
    peers: Arc<Mutex<BTreeMap<u32, u64>>>,
    peer_ips: Arc<Mutex<BTreeMap<IpAddr, u64>>>,
    blocked_from: Mutex<BTreeSet<u64>>,
    delay_from_ms: Mutex<BTreeMap<u64, u64>>,
    severed: AtomicBool,
    stopping: AtomicBool,
    live: Mutex<BTreeMap<u64, PeerConnection>>,
    next: AtomicU64,
    carried: AtomicU64,
    refused: AtomicU64,
    cut: AtomicU64,
}

impl PeerShared {
    fn blocked(&self) -> std::sync::MutexGuard<'_, BTreeSet<u64>> {
        self.blocked_from
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn delays(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, u64>> {
        self.delay_from_ms
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn delay_for(&self, from_node: Option<u64>) -> u64 {
        from_node
            .and_then(|node| self.delays().get(&node).copied())
            .unwrap_or(0)
    }

    fn live(&self) -> std::sync::MutexGuard<'_, BTreeMap<u64, PeerConnection>> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_blocked(&self, from_node: Option<u64>) -> bool {
        if self.severed.load(Ordering::SeqCst) {
            return true;
        }
        from_node.is_some_and(|node| self.blocked().contains(&node))
    }

    fn shut_matching(&self, predicate: impl Fn(Option<u64>) -> bool) -> u64 {
        let mut live = self.live();
        let ids: Vec<u64> = live
            .iter()
            .filter(|(_, conn)| predicate(conn.from_node))
            .map(|(id, _)| *id)
            .collect();
        let mut count = 0_u64;
        for id in ids {
            if let Some(conn) = live.remove(&id) {
                let _ = conn.stream.shutdown(Shutdown::Both);
                count += 1;
            }
        }
        count
    }
}

struct PeerNodeRelay {
    listen: SocketAddr,
    shared: Arc<PeerShared>,
    acceptor: Option<JoinHandle<()>>,
}

impl PeerNodeRelay {
    fn start(
        listen: SocketAddr,
        target: SocketAddr,
        peers: Arc<Mutex<BTreeMap<u32, u64>>>,
        peer_ips: Arc<Mutex<BTreeMap<IpAddr, u64>>>,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind(listen)?;
        let listen = listener.local_addr()?;
        let shared = Arc::new(PeerShared {
            listen,
            peers,
            peer_ips,
            blocked_from: Mutex::new(BTreeSet::new()),
            delay_from_ms: Mutex::new(BTreeMap::new()),
            severed: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            live: Mutex::new(BTreeMap::new()),
            next: AtomicU64::new(0),
            carried: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            cut: AtomicU64::new(0),
        });
        let accept_shared = Arc::clone(&shared);
        let acceptor = thread::Builder::new()
            .name("endurance-peer-relay".into())
            .spawn(move || peer_accept_loop(&listener, target, &accept_shared))?;
        Ok(Self {
            listen,
            shared,
            acceptor: Some(acceptor),
        })
    }

    fn sever_from(&self, from: u64) -> u64 {
        self.shared.blocked().insert(from);
        let cut = self.shared.shut_matching(|node| node == Some(from));
        self.shared.cut.fetch_add(cut, Ordering::SeqCst);
        cut
    }

    fn heal_from(&self, from: u64) {
        self.shared.blocked().remove(&from);
    }

    fn delay_from(&self, from: u64, millis: u64) -> io::Result<()> {
        if millis > u64::from(super::schedule::MAX_DELAY_MS) {
            return Err(super::invalid("delay exceeds the schedule bound"));
        }
        if millis == 0 {
            self.shared.delays().remove(&from);
        } else {
            self.shared.delays().insert(from, millis);
        }
        Ok(())
    }

    fn heal_all(&self) {
        self.shared.blocked().clear();
        self.shared.delays().clear();
        self.shared.severed.store(false, Ordering::SeqCst);
    }

    fn counters(&self) -> LinkCounters {
        LinkCounters {
            carried: self.shared.carried.load(Ordering::SeqCst),
            refused: self.shared.refused.load(Ordering::SeqCst),
            cut: self.shared.cut.load(Ordering::SeqCst),
        }
    }
}

impl Drop for PeerNodeRelay {
    fn drop(&mut self) {
        self.shared.stopping.store(true, Ordering::SeqCst);
        self.shared.shut_matching(|_| true);
        let _ = TcpStream::connect_timeout(&self.listen, Duration::from_secs(1));
        if let Some(acceptor) = self.acceptor.take() {
            let _ = acceptor.join();
        }
    }
}

fn peer_accept_loop(listener: &TcpListener, target: SocketAddr, shared: &Arc<PeerShared>) {
    for incoming in listener.incoming() {
        if shared.stopping.load(Ordering::SeqCst) {
            break;
        }
        let Ok(inbound) = incoming else {
            continue;
        };
        let from_node = inbound.peer_addr().ok().and_then(|peer| {
            let by_ip = shared
                .peer_ips
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&peer.ip())
                .copied();
            by_ip.or_else(|| identify_loopback_peer(peer, shared.listen, &shared.peers))
        });
        if shared.is_blocked(from_node) || shared.live().len() >= MAX_CONNECTIONS * 4 {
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
        if peer_carry(inbound, outbound, from_node, shared).is_err() {
            shared.refused.fetch_add(1, Ordering::SeqCst);
        }
    }
}

fn peer_carry(
    inbound: TcpStream,
    outbound: TcpStream,
    from_node: Option<u64>,
    shared: &Arc<PeerShared>,
) -> io::Result<()> {
    let id = shared.next.fetch_add(2, Ordering::SeqCst);
    {
        let mut live = shared.live();
        if shared.is_blocked(from_node) {
            let _ = inbound.shutdown(Shutdown::Both);
            let _ = outbound.shutdown(Shutdown::Both);
            return Ok(());
        }
        live.insert(
            id,
            PeerConnection {
                from_node,
                stream: inbound.try_clone()?,
            },
        );
        live.insert(
            id + 1,
            PeerConnection {
                from_node,
                stream: outbound.try_clone()?,
            },
        );
    }
    shared.carried.fetch_add(1, Ordering::SeqCst);
    for (from, to) in [
        (inbound.try_clone()?, outbound.try_clone()?),
        (outbound, inbound),
    ] {
        let shared = Arc::clone(shared);
        thread::Builder::new()
            .name("endurance-peer-copy".into())
            .spawn(move || {
                peer_copy(from, to, from_node, &shared);
                let mut live = shared.live();
                live.remove(&id);
                live.remove(&(id + 1));
            })?;
    }
    Ok(())
}

fn peer_copy(
    mut from: TcpStream,
    mut to: TcpStream,
    from_node: Option<u64>,
    shared: &Arc<PeerShared>,
) {
    let mut buffer = vec![0_u8; CHUNK_BYTES];
    loop {
        if shared.is_blocked(from_node) {
            break;
        }
        let read = match from.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(read) => read,
        };
        let delay = shared.delay_for(from_node);
        if delay > 0 {
            let until = Instant::now() + Duration::from_millis(delay);
            while Instant::now() < until {
                if shared.is_blocked(from_node) || shared.stopping.load(Ordering::SeqCst) {
                    break;
                }
                let remaining = until.saturating_duration_since(Instant::now());
                thread::sleep(remaining.min(Duration::from_millis(20)));
            }
        }
        if shared.is_blocked(from_node) || to.write_all(&buffer[..read]).is_err() {
            break;
        }
    }
    let _ = to.shutdown(Shutdown::Write);
    let _ = from.shutdown(Shutdown::Both);
}

#[cfg(target_os = "linux")]
fn identify_loopback_peer(
    peer: SocketAddr,
    listen: SocketAddr,
    peers: &Arc<Mutex<BTreeMap<u32, u64>>>,
) -> Option<u64> {
    let (SocketAddr::V4(peer), SocketAddr::V4(listen)) = (peer, listen) else {
        return None;
    };
    let expected_local = format!(
        "{:08X}:{:04X}",
        u32::from_ne_bytes(peer.ip().octets()),
        peer.port()
    );
    let expected_remote = format!(
        "{:08X}:{:04X}",
        u32::from_ne_bytes(listen.ip().octets()),
        listen.port()
    );
    let table = std::fs::read_to_string("/proc/net/tcp").ok()?;
    let inode = table.lines().skip(1).find_map(|line| {
        let mut columns = line.split_whitespace();
        let _slot = columns.next()?;
        let local = columns.next()?;
        let remote = columns.next()?;
        if local != expected_local || remote != expected_remote {
            return None;
        }
        columns.nth(6)
    })?;
    let needle = format!("socket:[{inode}]");
    let registered: Vec<(u32, u64)> = peers
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .map(|(&pid, &node)| (pid, node))
        .collect();
    for (pid, node) in registered {
        let Ok(entries) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
            continue;
        };
        for entry in entries.flatten() {
            if let Ok(target) = std::fs::read_link(entry.path())
                && target.to_str() == Some(needle.as_str())
            {
                return Some(node);
            }
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn identify_loopback_peer(
    _peer: SocketAddr,
    _listen: SocketAddr,
    _peers: &Arc<Mutex<BTreeMap<u32, u64>>>,
) -> Option<u64> {
    None
}

/// A per-node TCP relay mesh that identifies dialing local daemons by process
/// id (via `/proc/net/tcp` on Linux) so a harness can inject both symmetric
/// and non-transitive directed partitions without altering any product
/// protocol.
#[derive(Default)]
pub struct PeerRelayMesh {
    peers: Arc<Mutex<BTreeMap<u32, u64>>>,
    peer_ips: Arc<Mutex<BTreeMap<IpAddr, u64>>>,
    relays: BTreeMap<u64, PeerNodeRelay>,
}

impl PeerRelayMesh {
    /// Starts a relay for `node_id` listening on `listen` and forwarding to
    /// `target`.
    ///
    /// # Errors
    ///
    /// Fails if `node_id` already has a relay or the listener cannot bind.
    pub fn add_node(
        &mut self,
        node_id: u64,
        listen: SocketAddr,
        target: SocketAddr,
    ) -> io::Result<SocketAddr> {
        if self.relays.contains_key(&node_id) {
            return Err(super::invalid("the node already has a peer relay"));
        }
        let relay = PeerNodeRelay::start(
            listen,
            target,
            Arc::clone(&self.peers),
            Arc::clone(&self.peer_ips),
        )?;
        let bound = relay.listen;
        self.relays.insert(node_id, relay);
        Ok(bound)
    }

    /// Associates running daemon `pid` with `node_id`, replacing any prior PID
    /// recorded for `node_id`.
    pub fn register_pid(&self, node_id: u64, pid: u32) {
        let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        peers.retain(|_, existing| *existing != node_id);
        peers.insert(pid, node_id);
    }

    /// Associates a remote VM's private `ip` with `node_id`, replacing any
    /// prior IP recorded for `node_id` (used on separate cloud VMs).
    pub fn register_ip(&self, node_id: u64, ip: IpAddr) {
        let mut peer_ips = self.peer_ips.lock().unwrap_or_else(PoisonError::into_inner);
        peer_ips.retain(|_, existing| *existing != node_id);
        peer_ips.insert(ip, node_id);
    }

    /// Adds or clears `millis` of delay on the directed link `from -> to`.
    ///
    /// # Errors
    ///
    /// Fails if `millis` exceeds the schedule delay bound.
    pub fn delay_directed(&self, from: u64, to: u64, millis: u64) -> io::Result<()> {
        if let Some(relay) = self.relays.get(&to) {
            relay.delay_from(from, millis)?;
        }
        Ok(())
    }

    /// Severs the directed link `from -> to` and shuts down its live sockets.
    pub fn sever_directed(&self, from: u64, to: u64) -> u64 {
        self.relays
            .get(&to)
            .map_or(0, |relay| relay.sever_from(from))
    }

    /// Heals the directed link `from -> to`.
    pub fn heal_directed(&self, from: u64, to: u64) {
        if let Some(relay) = self.relays.get(&to) {
            relay.heal_from(from);
        }
    }

    /// Severs both directions between `a` and `b`.
    pub fn sever_pair(&self, a: u64, b: u64) -> u64 {
        self.sever_directed(a, b) + self.sever_directed(b, a)
    }

    /// Heals both directions between `a` and `b`.
    pub fn heal_pair(&self, a: u64, b: u64) {
        self.heal_directed(a, b);
        self.heal_directed(b, a);
    }

    /// Isolates `node` symmetrically from every other node in the mesh.
    pub fn isolate(&self, node: u64) -> u64 {
        let mut cut = 0_u64;
        for &other in self.relays.keys() {
            if other != node {
                cut += self.sever_pair(node, other);
            }
        }
        cut
    }

    /// Heals every directed link in the mesh.
    pub fn heal_all(&self) {
        for relay in self.relays.values() {
            relay.heal_all();
        }
    }

    /// Returns the relay's bound listen port for `node_id`.
    #[must_use]
    pub fn listen_port(&self, node_id: u64) -> Option<u16> {
        self.relays.get(&node_id).map(|relay| relay.listen.port())
    }

    /// Returns per-node relay counters.
    #[must_use]
    pub fn counters(&self) -> BTreeMap<u64, LinkCounters> {
        self.relays
            .iter()
            .map(|(&node, relay)| (node, relay.counters()))
            .collect()
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn peer_relay_mesh_severs_only_matching_dialing_pid() {
        let upstream = TcpListener::bind("127.0.0.1:0").expect("bind upstream");
        let upstream_addr = upstream.local_addr().expect("upstream addr");
        thread::spawn(move || {
            for stream in upstream.incoming().flatten() {
                thread::spawn(move || {
                    let mut stream = stream;
                    let mut buf = [0_u8; 64];
                    while let Ok(n) = stream.read(&mut buf) {
                        if n == 0 || stream.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let mut mesh = PeerRelayMesh::default();
        let relay_addr = mesh
            .add_node(2, SocketAddr::from(([127, 0, 0, 1], 0)), upstream_addr)
            .expect("add node 2");
        mesh.register_pid(1, std::process::id());

        let mut live = TcpStream::connect(relay_addr).expect("connect");
        live.set_read_timeout(Some(Duration::from_secs(5)))
            .expect("timeout");
        live.write_all(b"ping").expect("write");
        let mut back = [0_u8; 4];
        live.read_exact(&mut back).expect("read");
        assert_eq!(&back, b"ping");

        // Severing an unrelated sender (3 -> 2) leaves 1 -> 2 alive.
        assert_eq!(mesh.sever_directed(3, 2), 0);
        live.write_all(b"keep").expect("write");
        live.read_exact(&mut back).expect("read");
        assert_eq!(&back, b"keep");

        // Severing 1 -> 2 immediately cuts the live connection and refuses new ones.
        assert!(mesh.sever_directed(1, 2) >= 1);
        assert!(matches!(live.read(&mut back), Ok(0) | Err(_)));
        let mut refused = TcpStream::connect(relay_addr).expect("connect refused");
        refused
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("timeout");
        let _ = refused.write_all(b"x");
        assert!(matches!(refused.read(&mut back), Ok(0) | Err(_)));

        // Healing 1 -> 2 restores traffic.
        mesh.heal_directed(1, 2);
        let mut healed = TcpStream::connect(relay_addr).expect("connect healed");
        healed
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("timeout");
        healed.write_all(b"back").expect("write");
        healed.read_exact(&mut back).expect("read");
        assert_eq!(&back, b"back");
    }
}
