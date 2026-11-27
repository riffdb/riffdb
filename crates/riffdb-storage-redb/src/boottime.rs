//! The suspension-counting clock that ADR-0387 decision 7 moves the data
//! lease to (annex 4.3): `CLOCK_BOOTTIME`, which, unlike `CLOCK_MONOTONIC`,
//! keeps counting while the system is suspended. It is read with safe rustix
//! `clock_gettime` (the `time` feature, approved by the maintainer on
//! 2026-11-27). No other platform offers this clock to the control plane, so
//! everywhere else the reading is refused, never replaced by a monotonic one.

/// `CLOCK_BOOTTIME` cannot be read on this platform, or its reading does not
/// fit nanoseconds in a `u64`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BoottimeUnavailable;

impl std::fmt::Display for BoottimeUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the suspension-counting boot-time clock is unavailable on this platform")
    }
}

impl std::error::Error for BoottimeUnavailable {}

/// Nanoseconds on `CLOCK_BOOTTIME` since boot.
#[cfg(target_os = "linux")]
pub fn read_boottime_nanos() -> Result<u64, BoottimeUnavailable> {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    let seconds = u64::try_from(now.tv_sec).map_err(|_| BoottimeUnavailable)?;
    let nanos = u64::try_from(now.tv_nsec).map_err(|_| BoottimeUnavailable)?;
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|whole| whole.checked_add(nanos))
        .ok_or(BoottimeUnavailable)
}

/// Nanoseconds on `CLOCK_BOOTTIME` since boot: refused off Linux.
#[cfg(not(target_os = "linux"))]
pub fn read_boottime_nanos() -> Result<u64, BoottimeUnavailable> {
    Err(BoottimeUnavailable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn boottime_reads_and_never_runs_behind_the_monotonic_clock() {
        let monotonic = || {
            let now = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
            u64::try_from(now.tv_sec).unwrap() * 1_000_000_000 + u64::try_from(now.tv_nsec).unwrap()
        };
        let boot_before = read_boottime_nanos().unwrap();
        let mono_before = monotonic();
        let spin = std::time::Instant::now();
        while spin.elapsed() < std::time::Duration::from_millis(2) {
            std::hint::spin_loop();
        }
        let mono_after = monotonic();
        let boot_after = read_boottime_nanos().unwrap();
        // Boot time counts at least what monotonic time does: suspension is
        // the only difference between them.
        assert!(boot_after - boot_before >= mono_after - mono_before);
        // Read after the monotonic clock, boot time is never behind it.
        let mono = monotonic();
        assert!(read_boottime_nanos().unwrap() >= mono);
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn boottime_is_refused_off_linux() {
        assert_eq!(read_boottime_nanos(), Err(BoottimeUnavailable));
    }
}
