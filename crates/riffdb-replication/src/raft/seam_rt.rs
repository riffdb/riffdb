//! OpenRaft [`AsyncRuntime`] adapter over the ADR-0423 decision 3 seam ports.
//!
//! This module is the sole adapter in `riffdb-replication` permitted to bridge
//! OpenRaft's `AsyncRuntime` trait to `riffdb_commit::seam_ports` (and, in
//! production builds without `test-fixtures`, directly to OpenRaft's default
//! `TokioRuntime` RNG).

use std::future::Future;
use std::io;
use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::time::Duration;

use openraft::impls::TokioRuntime;
use openraft::rt::{AsyncRuntime, Instant as OpenRaftInstant, OptionalSend};
use riffdb_commit::seam_ports::{
    self, SeamInstant, SeamJoinError, SeamJoinHandle, SeamSleep, SeamTimeout, SeamTimeoutError,
};

/// Monotonic instant implementing [`openraft::rt::Instant`] over [`SeamInstant`].
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) struct SeamOpenRaftInstant(pub(crate) SeamInstant);

impl Add<Duration> for SeamOpenRaftInstant {
    type Output = Self;

    fn add(self, rhs: Duration) -> Self::Output {
        Self(self.0 + rhs)
    }
}

impl AddAssign<Duration> for SeamOpenRaftInstant {
    fn add_assign(&mut self, rhs: Duration) {
        self.0 += rhs;
    }
}

impl Sub<Duration> for SeamOpenRaftInstant {
    type Output = Self;

    fn sub(self, rhs: Duration) -> Self::Output {
        Self(self.0 - rhs)
    }
}

impl SubAssign<Duration> for SeamOpenRaftInstant {
    fn sub_assign(&mut self, rhs: Duration) {
        self.0 -= rhs;
    }
}

impl Sub<SeamOpenRaftInstant> for SeamOpenRaftInstant {
    type Output = Duration;

    fn sub(self, rhs: SeamOpenRaftInstant) -> Self::Output {
        self.0 - rhs.0
    }
}

impl OpenRaftInstant for SeamOpenRaftInstant {
    fn now() -> Self {
        Self(seam_ports::now())
    }
}

/// OpenRaft runtime backed by [`riffdb_commit::seam_ports`].
///
/// In production builds (`not(feature = "test-fixtures")`), every call
/// dispatches statically to tokio and OS entropy with no simulated path
/// compiled in. Under `test-fixtures`, an active single-threaded simulator
/// drives timers, spawns, clocks, and consensus jitter deterministically.
#[derive(Debug)]
pub(crate) struct SeamOpenRaftRuntime;

#[cfg(feature = "test-fixtures")]
type SeamThreadRng = <openraft::rt::deterministic_rng::DeterministicRng<
    openraft::impls::TokioRuntime,
> as AsyncRuntime>::ThreadLocalRng;

#[cfg(not(feature = "test-fixtures"))]
type SeamThreadRng = <openraft::impls::TokioRuntime as AsyncRuntime>::ThreadLocalRng;

#[cfg(feature = "test-fixtures")]
fn next_sim_or_test_seed() -> u64 {
    let mut bytes = [0u8; 8];
    if let Some(Ok(())) = seam_ports::try_fill_sim_entropy(&mut bytes) {
        return u64::from_le_bytes(bytes);
    }
    // Non-simulated test running with `test-fixtures`: derive a non-repeating
    // seed without pulling `rand` into `riffdb-replication`'s dependency tree.
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher as _, Hasher as _};
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    hasher.finish()
}

#[cfg(feature = "test-fixtures")]
fn seeded_small_rng(seed: u64) -> SeamThreadRng {
    use openraft::rt::deterministic_rng::DeterministicRng;

    let mut fut = std::pin::pin!(DeterministicRng::<openraft::impls::TokioRuntime>::scope(
        seed,
        async { DeterministicRng::<openraft::impls::TokioRuntime>::thread_rng() },
    ));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    match fut.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(rng) => rng,
        std::task::Poll::Pending => {
            unreachable!("DeterministicRng::thread_rng future is immediately ready")
        }
    }
}

impl AsyncRuntime for SeamOpenRaftRuntime {
    type JoinError = SeamJoinError;
    type JoinHandle<T: OptionalSend + 'static> = SeamJoinHandle<T>;
    type Sleep = SeamSleep;
    type Instant = SeamOpenRaftInstant;
    type TimeoutError = SeamTimeoutError;
    type Timeout<R, T: Future<Output = R> + OptionalSend> = SeamTimeout<T>;
    type ThreadLocalRng = SeamThreadRng;

    #[inline]
    fn spawn<T>(future: T) -> Self::JoinHandle<T::Output>
    where
        T: Future + OptionalSend + 'static,
        T::Output: OptionalSend + 'static,
    {
        seam_ports::spawn(future)
    }

    #[inline]
    fn sleep(duration: Duration) -> Self::Sleep {
        seam_ports::sleep(duration)
    }

    #[inline]
    fn sleep_until(deadline: Self::Instant) -> Self::Sleep {
        seam_ports::sleep_until(deadline.0)
    }

    #[inline]
    fn timeout<R, F: Future<Output = R> + OptionalSend>(
        duration: Duration,
        future: F,
    ) -> Self::Timeout<R, F> {
        seam_ports::timeout(duration, future)
    }

    #[inline]
    fn timeout_at<R, F: Future<Output = R> + OptionalSend>(
        deadline: Self::Instant,
        future: F,
    ) -> Self::Timeout<R, F> {
        seam_ports::timeout_at(deadline.0, future)
    }

    #[inline]
    fn is_panic(join_error: &Self::JoinError) -> bool {
        join_error.is_panic()
    }

    #[inline]
    fn thread_rng() -> Self::ThreadLocalRng {
        #[cfg(feature = "test-fixtures")]
        {
            seeded_small_rng(next_sim_or_test_seed())
        }
        #[cfg(not(feature = "test-fixtures"))]
        {
            openraft::impls::TokioRuntime::thread_rng()
        }
    }

    type Mpsc = <TokioRuntime as AsyncRuntime>::Mpsc;
    type Watch = <TokioRuntime as AsyncRuntime>::Watch;
    type Oneshot = <TokioRuntime as AsyncRuntime>::Oneshot;
    type Mutex<T: OptionalSend + 'static> = <TokioRuntime as AsyncRuntime>::Mutex<T>;

    fn new(_threads: usize) -> Self {
        Self
    }

    fn block_on<F, T>(&mut self, future: F) -> T
    where
        F: Future<Output = T>,
    {
        openraft::impls::TokioRuntime::new(1).block_on(future)
    }

    async fn spawn_blocking<F, T>(f: F) -> Result<T, io::Error>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        seam_ports::spawn_blocking(f)
            .await
            .map_err(|_| io::Error::other("spawn_blocking task cancelled"))
    }
}
