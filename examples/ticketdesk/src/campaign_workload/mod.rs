//! Multi-node endurance campaign workload (`ADR-0385` decisions 6 and 7, `WP-973`).
//!
//! Drives the TicketDesk campaign application (`desk`), the OrderDesk saga
//! application (`orders`), and the over-bound projection database (`wide`)
//! using generated application facades, open-loop rate & burst pacing,
//! follower reads at every consistency policy, columnar views, vector index
//! writes and ANN recall checks, durable consumers and outbox accounting,
//! hosted MCP sessions, and `riffdb.multi-node-endurance-history/v1` recording.

pub mod desk;
pub mod history;
pub mod mcp;
pub mod open_loop;
pub mod orders;

use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;

/// Schema string for `fixtures/endurance/campaign-workload-v1.json`.
pub const WORKLOAD_MANIFEST_SCHEMA: &str = "riffdb.multi-node-endurance-workload/v1";

/// Declared per-node memory model term including the ANN graph cache limit
/// (`ADR-0385` decision 16, `WP-973`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NodeMemoryModel {
    /// Fixed process base overhead in bytes.
    pub fixed_base_bytes: u64,
    /// Declared ANN graph cache memory limit in bytes.
    pub ann_cache_limit_bytes: u64,
    /// Maximum allowed resident set size in bytes.
    pub max_rss_bytes: u64,
}

/// Per-language progress frontier reported by Go, TypeScript, Python, and Rust
/// campaign workers so a stalled language fails the run (`ADR-0385` decision 7).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LanguageFrontier {
    /// Worker identifier.
    pub worker: String,
    /// Language name (`rust`, `go`, `typescript`, `python`).
    pub language: String,
    /// Successful commands completed.
    pub commands_ok: u64,
    /// Successful reads completed.
    pub reads_ok: u64,
    /// Successful sagas settled.
    pub sagas_ok: u64,
    /// Highest observed commit sequence.
    pub highest_commit_sequence: u64,
    /// Highest observed read snapshot sequence.
    pub highest_snapshot_sequence: u64,
}

/// Deterministic 64-bit PRNG (SplitMix64) for reproducible campaign workloads.
#[derive(Clone, Copy, Debug)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Seeds a deterministic generator.
    #[must_use]
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Produces the next deterministic `u64`.
    #[must_use]
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Builds a canonical lowercase hyphenated UUIDv7-shaped identifier from
/// deterministic `(domain, hi, lo)` coordinates.
#[must_use]
pub fn deterministic_uuid(domain: u8, hi: u64, lo: u64) -> String {
    let mut bytes = [0_u8; 16];
    bytes[0] = 0x01;
    bytes[1] = 0x93;
    bytes[2] = domain;
    let hi_bytes = hi.to_be_bytes();
    bytes[3] = hi_bytes[3];
    bytes[4] = hi_bytes[4];
    bytes[5] = hi_bytes[5];
    bytes[6] = (0x70) | (hi_bytes[6] & 0x0f);
    bytes[7] = hi_bytes[7];
    let lo_bytes = lo.to_be_bytes();
    bytes[8] = (0x80) | (lo_bytes[0] & 0x3f);
    bytes[9..16].copy_from_slice(&lo_bytes[1..8]);
    let mut hex = String::with_capacity(36);
    for (i, b) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            hex.push('-');
        }
        use std::fmt::Write as _;
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// Generates a deterministic unit-normalized finite vector of `dims` floats
/// suitable for cosine ANN search.
#[must_use]
pub fn deterministic_vector(rng: &mut SplitMix64, dims: usize) -> Vec<f32> {
    let mut raw = Vec::with_capacity(dims);
    let mut sum_sq = 0.0_f64;
    for _ in 0..dims {
        let bits = (rng.next_u64() % 2001) as i64 - 1000;
        let val = (bits as f64) / 1000.0;
        sum_sq += val * val;
        raw.push(val);
    }
    let norm = sum_sq.sqrt().max(1e-6);
    raw.into_iter().map(|v| (v / norm) as f32).collect()
}

/// Computes exact top-`k` cosine nearest neighbor IDs (ascending cosine
/// distance = descending cosine similarity, tie-broken by ID) for checkpoint
/// recall verification.
#[must_use]
pub fn exact_top_k_cosine(
    corpus: &BTreeMap<String, Vec<f32>>,
    query: &[f32],
    k: usize,
) -> Vec<String> {
    let q_norm = query
        .iter()
        .map(|v| f64::from(*v) * f64::from(*v))
        .sum::<f64>()
        .sqrt()
        .max(1e-12);
    let mut scored: Vec<(f64, &String)> = corpus
        .iter()
        .map(|(id, vec)| {
            let dot: f64 = vec
                .iter()
                .zip(query.iter())
                .map(|(a, b)| f64::from(*a) * f64::from(*b))
                .sum();
            let v_norm = vec
                .iter()
                .map(|v| f64::from(*v) * f64::from(*v))
                .sum::<f64>()
                .sqrt()
                .max(1e-12);
            let cosine_distance = 1.0 - (dot / (v_norm * q_norm));
            (cosine_distance, id)
        })
        .collect();
    scored.sort_by(|(d1, id1), (d2, id2)| {
        d1.partial_cmp(d2)
            .unwrap_or(Ordering::Equal)
            .then_with(|| id1.cmp(id2))
    });
    scored
        .into_iter()
        .take(k)
        .map(|(_, id)| id.clone())
        .collect()
}
