//! The campaign latency histogram (ADR-0385 decision 16).
//!
//! It covers exactly 1 microsecond to 120 seconds with log-linear buckets of
//! 128 sub-buckets per power of two (relative error below 1/128), keeps the
//! exact maximum beside the buckets, and has no overflow bucket: a sample
//! outside the range is refused, and the caller fails the window instead of
//! hiding the sample. Every language's operations are measured by this one
//! histogram from their recorded invoke and return times on the shared clock,
//! so no language computes percentiles of its own.

use serde::Serialize;

/// The smallest accepted sample, in nanoseconds.
pub const MIN_NS: u64 = 1_000;
/// The largest accepted sample, in nanoseconds.
pub const MAX_NS: u64 = 120_000_000_000;
const SUB_BITS: u32 = 7;
const SUB: u64 = 1 << SUB_BITS;
/// floor(log2(MIN_NS)).
const FIRST_OCTAVE: u32 = 9;
/// floor(log2(MAX_NS)).
const LAST_OCTAVE: u32 = 36;
/// The number of buckets.
pub const BUCKETS: usize = ((LAST_OCTAVE - FIRST_OCTAVE + 1) as usize) * SUB as usize;

/// A sample outside 1 microsecond to 120 seconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OutOfRange(pub u64);

/// A latency histogram with an exact maximum and no overflow bucket.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LatencyHistogram {
    counts: Vec<u64>,
    total: u64,
    max: u64,
}

/// The reported percentiles of one histogram, in nanoseconds. Each percentile
/// is its bucket's upper bound, clamped to the exact maximum.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct LatencySummary {
    /// Samples recorded.
    pub count: u64,
    /// 50th percentile.
    pub p50_ns: u64,
    /// 95th percentile.
    pub p95_ns: u64,
    /// 99th percentile.
    pub p99_ns: u64,
    /// 99.9th percentile.
    pub p999_ns: u64,
    /// The exact maximum.
    pub max_ns: u64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    /// An empty histogram.
    #[must_use]
    pub fn new() -> Self {
        Self {
            counts: vec![0; BUCKETS],
            total: 0,
            max: 0,
        }
    }

    /// The bucket a sample falls in.
    ///
    /// # Errors
    ///
    /// Returns [`OutOfRange`] for a sample outside the covered range.
    pub fn bucket(sample_ns: u64) -> Result<usize, OutOfRange> {
        if !(MIN_NS..=MAX_NS).contains(&sample_ns) {
            return Err(OutOfRange(sample_ns));
        }
        let octave = 63 - sample_ns.leading_zeros();
        let sub = (sample_ns >> (octave - SUB_BITS)) - SUB;
        Ok(((octave - FIRST_OCTAVE) as usize) * SUB as usize + sub as usize)
    }

    /// The largest sample a bucket holds.
    #[must_use]
    pub fn upper_bound(bucket: usize) -> u64 {
        let octave = FIRST_OCTAVE + (bucket / SUB as usize) as u32;
        let sub = (bucket % SUB as usize) as u64;
        ((SUB + sub + 1) << (octave - SUB_BITS)) - 1
    }

    /// Records one sample.
    ///
    /// # Errors
    ///
    /// Returns [`OutOfRange`], recording nothing, for a sample outside the
    /// covered range.
    pub fn record(&mut self, sample_ns: u64) -> Result<(), OutOfRange> {
        let bucket = Self::bucket(sample_ns)?;
        self.counts[bucket] += 1;
        self.total += 1;
        self.max = self.max.max(sample_ns);
        Ok(())
    }

    /// Samples recorded.
    #[must_use]
    pub const fn count(&self) -> u64 {
        self.total
    }

    /// The exact maximum, or 0 when empty.
    #[must_use]
    pub const fn max(&self) -> u64 {
        self.max
    }

    /// The `numerator / denominator` quantile: the upper bound of the bucket
    /// holding that rank, clamped to the exact maximum; 0 when empty.
    #[must_use]
    pub fn quantile(&self, numerator: u64, denominator: u64) -> u64 {
        if self.total == 0 || denominator == 0 {
            return 0;
        }
        // The smallest rank r with r / total >= numerator / denominator.
        let rank = (u128::from(self.total) * u128::from(numerator))
            .div_ceil(u128::from(denominator))
            .max(1);
        let mut seen = 0u128;
        for (bucket, count) in self.counts.iter().enumerate() {
            seen += u128::from(*count);
            if seen >= rank {
                return Self::upper_bound(bucket).min(self.max);
            }
        }
        self.max
    }

    /// The reported summary.
    #[must_use]
    pub fn summary(&self) -> LatencySummary {
        LatencySummary {
            count: self.total,
            p50_ns: self.quantile(50, 100),
            p95_ns: self.quantile(95, 100),
            p99_ns: self.quantile(99, 100),
            p999_ns: self.quantile(999, 1000),
            max_ns: self.max,
        }
    }
}
