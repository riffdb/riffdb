use super::*;
use std::sync::atomic::AtomicUsize;
use std::task::{Wake, Waker};
use tokio_stream::StreamExt;

struct WakeCount(AtomicUsize);
impl Wake for WakeCount {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test(start_paused = true)]
async fn duplex_idle_timeout_wakes_both_read_and_write_pollers() {
    let (io, _peer) = tokio::io::duplex(1);
    let mut incoming = BoundedIncoming::new(
        tokio_stream::iter([Ok::<_, io::Error>(io)]),
        NonZeroU32::new(1).unwrap(),
        Duration::from_secs(1),
        None,
    );
    let mut connection = incoming.next().await.unwrap().unwrap();
    let read_wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
    let write_wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
    let read_waker = Waker::from(read_wakes.clone());
    let write_waker = Waker::from(write_wakes.clone());
    let mut read_cx = Context::from_waker(&read_waker);
    let mut write_cx = Context::from_waker(&write_waker);
    let mut bytes = [0; 1];
    let mut buffer = ReadBuf::new(&mut bytes);
    assert!(
        Pin::new(&mut connection)
            .poll_read(&mut read_cx, &mut buffer)
            .is_pending()
    );
    assert!(matches!(
        Pin::new(&mut connection).poll_write(&mut write_cx, b"x"),
        Poll::Ready(Ok(1))
    ));
    assert!(
        Pin::new(&mut connection)
            .poll_write(&mut write_cx, b"y")
            .is_pending()
    );
    read_wakes.0.store(0, Ordering::SeqCst);
    write_wakes.0.store(0, Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(read_wakes.0.load(Ordering::SeqCst) > 0);
    assert!(write_wakes.0.load(Ordering::SeqCst) > 0);
    assert!(
        matches!(Pin::new(&mut connection).poll_read(&mut read_cx, &mut buffer), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::TimedOut)
    );
    assert!(
        matches!(Pin::new(&mut connection).poll_write(&mut write_cx, b"y"), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::TimedOut)
    );
}

// req: SEC-001, NET-001
#[tokio::test(start_paused = true)]
async fn server_keepalive_activity_does_not_extend_an_unauthenticated_connection() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (io, mut peer) = tokio::io::duplex(64);
    let mut incoming = BoundedIncoming::new(
        tokio_stream::iter([Ok::<_, io::Error>(io)]),
        NonZeroU32::new(4).unwrap(),
        Duration::from_secs(300),
        None,
    );
    let mut connection = incoming.next().await.unwrap().unwrap();
    // Simulate periodic server HTTP/2 keepalive PING writes and client PING ACK
    // reads without ever authenticating an application request.
    for _ in 0..4 {
        tokio::time::advance(Duration::from_secs(5)).await;
        if connection.write_all(b"PING").await.is_err() {
            return;
        }
        let mut ping = [0u8; 4];
        let _ = peer.read_exact(&mut ping).await;
        let _ = peer.write_all(b"PONG").await;
        let mut pong = [0u8; 4];
        if connection.read_exact(&mut pong).await.is_err() {
            return;
        }
    }
    panic!(
        "unauthenticated connection survived 20s of keepalive PING/PONG traffic without timing out"
    );
}

// req: SEC-001, NET-001
#[tokio::test(start_paused = true)]
async fn authenticated_connection_releases_pre_auth_slot_and_survives_past_pre_auth_deadline() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (io1, mut peer1) = tokio::io::duplex(64);
    let (io2, _peer2) = tokio::io::duplex(64);
    let (io3, _peer3) = tokio::io::duplex(64);
    let mut incoming = BoundedIncoming::new(
        tokio_stream::iter([
            Ok::<_, io::Error>(io1),
            Ok::<_, io::Error>(io2),
            Ok::<_, io::Error>(io3),
        ]),
        NonZeroU32::new(4).unwrap(),
        Duration::from_secs(300),
        None,
    );
    let mut conn1 = incoming.next().await.unwrap().unwrap();
    let _conn2 = incoming.next().await.unwrap().unwrap();
    // With max_connections=4, pre_auth_slot_limit is 2; authenticating conn1
    // releases its pre-auth slot so a third connection can be admitted.
    conn1.auth_state().mark_authenticated();
    let conn3 = incoming.next().await;
    assert!(
        conn3.is_some(),
        "authenticating conn1 must free a pre-auth slot for conn3"
    );
    // conn1 now survives past the 15s pre-auth deadline while active.
    for _ in 0..4 {
        tokio::time::advance(Duration::from_secs(5)).await;
        conn1.write_all(b"DATA").await.unwrap();
        let mut buf = [0u8; 4];
        peer1.read_exact(&mut buf).await.unwrap();
    }
}

#[test]
fn pre_auth_pool_enforces_per_peer_fairness_without_starving_other_peers() {
    use std::net::{IpAddr, Ipv4Addr};

    let pool = crate::connection_auth::PreAuthAdmissionPool::new(128);
    let peer_a = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10));
    let peer_b = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 20));
    let per_peer = crate::connection_auth::pre_auth_per_peer_slot_limit(128);
    assert_eq!(per_peer, 16);

    let mut held_a = Vec::new();
    for _ in 0..per_peer {
        held_a.push(
            pool.try_acquire(Some(peer_a))
                .expect("peer A admitted within per-peer cap"),
        );
    }
    assert!(
        pool.try_acquire(Some(peer_a)).is_none(),
        "peer A must be capped at per-peer pre-auth limit"
    );

    // Peer B is unaffected and admitted immediately.
    let permit_b = pool
        .try_acquire(Some(peer_b))
        .expect("peer B must not be starved by peer A");

    // Authenticating one of peer A's connections releases its pre-auth slot.
    let auth_a =
        crate::connection_auth::ConnectionAuthState::unauthenticated(held_a.pop().expect("permit"));
    auth_a.mark_authenticated();
    let replacement = pool
        .try_acquire(Some(peer_a))
        .expect("peer A regains slot once authenticated");
    drop((replacement, permit_b, held_a));

    // Loopback clients share one host IP and are bounded by the global pre-auth
    // pool rather than the remote per-peer cap.
    let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let mut held_loopback = Vec::new();
    for _ in 0..(per_peer + 4) {
        held_loopback.push(
            pool.try_acquire(Some(loopback))
                .expect("loopback admitted past remote per-peer cap within global budget"),
        );
    }
    drop(held_loopback);

    // Explicit per-peer override allows raising the cap for NAT/proxy peers.
    let nat_pool = crate::connection_auth::PreAuthAdmissionPool::with_per_peer_override(
        128,
        NonZeroU32::new(32),
    );
    let mut held_nat = Vec::new();
    for _ in 0..32 {
        held_nat.push(
            nat_pool
                .try_acquire(Some(peer_a))
                .expect("configured per-peer cap admitted"),
        );
    }
    assert!(
        nat_pool.try_acquire(Some(peer_a)).is_none(),
        "configured per-peer cap enforced"
    );
    drop(held_nat);
}
