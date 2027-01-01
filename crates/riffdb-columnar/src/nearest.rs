//! Exact nearest-neighbor search for the vector projection reference path.
//!
//! This module provides brute-force (exact) K-nearest-neighbor search over
//! org-partitioned vector segments. It is the reference implementation for
//! WP-593 and the ground-truth recall harness for WP-594's approximate tier.
//!
//! `exact_knn` ranks exactly the candidate slice it is given. Callers own
//! candidate assembly; the engine entry point
//! [`crate::nearest_query_snapshot_with_admission`] applies org scoping and predicate
//! filtering BEFORE building that slice (VEC-006/VEC-007: the filter runs
//! before distance ranking).

#![forbid(unsafe_code)]

use riffdb_types::{CanonicalVector, DistanceMetric};

/// One scored candidate from a nearest-neighbor search.
#[derive(Clone, Debug)]
pub struct ScoredCandidate {
    /// Index into the candidate set (caller maps to entity identity).
    pub index: usize,
    /// Distance from the query vector (lower is closer for all metrics).
    pub distance: f32,
}

/// Typed rejection of a malformed KNN input.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NearestError {
    /// A candidate's dimension differs from the query vector's dimension.
    ///
    /// Recoverable runtime condition (for example dimension skew across a
    /// projection segment mid-migration): a typed error, never a panic.
    DimensionMismatch {
        /// The query vector's dimension.
        query: u32,
        /// The offending candidate's dimension.
        candidate: u32,
        /// Index of the offending candidate in the input slice.
        index: usize,
    },
}

impl std::fmt::Display for NearestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DimensionMismatch {
                query,
                candidate,
                index,
            } => write!(
                f,
                "candidate {index} has dimension {candidate}; the query vector has {query}"
            ),
        }
    }
}

impl std::error::Error for NearestError {}

/// Performs exact KNN over a set of candidate vectors.
///
/// Crate-private on purpose: [`crate::nearest_query_snapshot`] is the only
/// entry point, so org scoping and predicate filtering can never be bypassed
/// by ranking a hand-assembled candidate slice (VEC-006/VEC-007).
///
/// # Arguments
/// * `query` - The query vector
/// * `candidates` - The candidate vectors (already org-scoped and filtered)
/// * `metric` - The distance metric to use
/// * `k` - Maximum results to return
///
/// # Returns
/// Up to `k` results sorted by distance ascending (closest first), or a
/// typed error if any candidate's dimension differs from the query's.
pub(crate) fn exact_knn(
    query: &CanonicalVector,
    candidates: &[&CanonicalVector],
    metric: DistanceMetric,
    k: u32,
) -> Result<Vec<ScoredCandidate>, NearestError> {
    if candidates.is_empty() || k == 0 {
        return Ok(Vec::new());
    }

    let k = k as usize;
    let mut scored = Vec::with_capacity(candidates.len());
    for (index, candidate) in candidates.iter().enumerate() {
        if candidate.dimension() != query.dimension() {
            return Err(NearestError::DimensionMismatch {
                query: query.dimension(),
                candidate: candidate.dimension(),
                index,
            });
        }
        scored.push(ScoredCandidate {
            index,
            distance: compute_distance(query.components(), candidate.components(), metric),
        });
    }

    // Partial selection retains only the top-k candidates before sorting them.
    // Tie-breaking by candidate index preserves the exact stable order of a
    // full `sort_by(|a, b| a.distance.total_cmp(&b.distance))` over input order.
    let cmp = |a: &ScoredCandidate, b: &ScoredCandidate| {
        a.distance
            .total_cmp(&b.distance)
            .then_with(|| a.index.cmp(&b.index))
    };
    if scored.len() > k {
        scored.select_nth_unstable_by(k - 1, cmp);
        scored.truncate(k);
    }
    scored.sort_unstable_by(cmp);
    Ok(scored)
}

#[cfg(test)]
std::thread_local! { pub(crate) static DISTANCE_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Computes the distance between two equal-dimension vectors under the given metric.
///
/// Canonical vectors carry only finite components, but accumulation over
/// finite inputs can still overflow to an infinity or produce NaN. EVERY
/// non-finite result — NaN, `+infinity`, and `-infinity` alike — is mapped
/// to `+infinity` so an unrankable pair deterministically sorts last.
/// Sanitizing only NaN previously let a dot-product overflow return
/// `-infinity`, which is not NaN and therefore sorted FIRST: one row of
/// large finite components deterministically seized rank 0 of every
/// dot-product result.
#[inline]
pub(crate) fn compute_distance(a: &[f32], b: &[f32], metric: DistanceMetric) -> f32 {
    #[cfg(test)]
    DISTANCE_COUNT.set(DISTANCE_COUNT.get() + 1);
    let distance = match metric {
        DistanceMetric::Cosine => cosine_distance(a, b),
        DistanceMetric::Euclidean => euclidean_distance(a, b),
        DistanceMetric::DotProduct => dot_product_distance(a, b),
    };
    if distance.is_finite() {
        distance
    } else {
        f32::INFINITY
    }
}

/// Computes the dot product of two equal-length slices with 8-way independent
/// accumulators so LLVM auto-vectorizes cleanly without `unsafe`.
#[inline]
pub(crate) fn dot_product_slices(a: &[f32], b: &[f32]) -> f32 {
    let mut s0 = 0.0_f32;
    let mut s1 = 0.0_f32;
    let mut s2 = 0.0_f32;
    let mut s3 = 0.0_f32;
    let mut s4 = 0.0_f32;
    let mut s5 = 0.0_f32;
    let mut s6 = 0.0_f32;
    let mut s7 = 0.0_f32;
    let a_chunks = a.chunks_exact(8);
    let b_chunks = b.chunks_exact(8);
    let a_rem = a_chunks.remainder();
    let b_rem = b_chunks.remainder();
    for (ac, bc) in a_chunks.zip(b_chunks) {
        s0 += ac[0] * bc[0];
        s1 += ac[1] * bc[1];
        s2 += ac[2] * bc[2];
        s3 += ac[3] * bc[3];
        s4 += ac[4] * bc[4];
        s5 += ac[5] * bc[5];
        s6 += ac[6] * bc[6];
        s7 += ac[7] * bc[7];
    }
    let mut dot = ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7));
    for (&ai, &bi) in a_rem.iter().zip(b_rem.iter()) {
        dot += ai * bi;
    }
    dot
}

/// Computes the squared L2 norm of a vector slice with 8-way accumulators.
#[inline]
pub(crate) fn squared_norm_slice(a: &[f32]) -> f32 {
    let mut s0 = 0.0_f32;
    let mut s1 = 0.0_f32;
    let mut s2 = 0.0_f32;
    let mut s3 = 0.0_f32;
    let mut s4 = 0.0_f32;
    let mut s5 = 0.0_f32;
    let mut s6 = 0.0_f32;
    let mut s7 = 0.0_f32;
    let a_chunks = a.chunks_exact(8);
    let a_rem = a_chunks.remainder();
    for ac in a_chunks {
        s0 += ac[0] * ac[0];
        s1 += ac[1] * ac[1];
        s2 += ac[2] * ac[2];
        s3 += ac[3] * ac[3];
        s4 += ac[4] * ac[4];
        s5 += ac[5] * ac[5];
        s6 += ac[6] * ac[6];
        s7 += ac[7] * ac[7];
    }
    let mut norm = ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7));
    for &ai in a_rem {
        norm += ai * ai;
    }
    norm
}

/// Precomputes `1.0 / ||v||_2` for fast cosine distance:
/// - `0.0` when `||v||_2 == 0.0` (undefined cosine -> distance `1.0`),
/// - `f32::NAN` when `||v||_2^2` overflows (propagates to `f32::INFINITY`),
/// - `1.0 / norm_sq.sqrt()` otherwise.
#[inline]
pub(crate) fn inverse_norm_slice(a: &[f32]) -> f32 {
    let norm_sq = squared_norm_slice(a);
    if !norm_sq.is_finite() {
        f32::NAN
    } else if norm_sq == 0.0 {
        0.0
    } else {
        1.0 / norm_sq.sqrt()
    }
}

/// Computes distance using precomputed inverse L2 norms when `metric == Cosine`.
#[inline]
pub(crate) fn compute_distance_with_inv_norms(
    a: &[f32],
    inv_norm_a: f32,
    b: &[f32],
    inv_norm_b: f32,
    metric: DistanceMetric,
) -> f32 {
    #[cfg(test)]
    DISTANCE_COUNT.set(DISTANCE_COUNT.get() + 1);
    let distance = match metric {
        DistanceMetric::Cosine => {
            if inv_norm_a.is_nan() || inv_norm_b.is_nan() {
                f32::NAN
            } else if inv_norm_a == 0.0 || inv_norm_b == 0.0 {
                1.0
            } else {
                let dot = dot_product_slices(a, b);
                1.0 - (dot * inv_norm_a * inv_norm_b)
            }
        }
        DistanceMetric::Euclidean => euclidean_distance(a, b),
        DistanceMetric::DotProduct => dot_product_distance(a, b),
    };
    if distance.is_finite() {
        distance
    } else {
        f32::INFINITY
    }
}

/// Cosine distance = 1 - cosine_similarity.
/// Range: [0, 2] where 0 = identical direction.
#[inline]
fn cosine_distance(a: &[f32], b: &[f32]) -> f32 {
    let mut dot0 = 0.0_f32;
    let mut dot1 = 0.0_f32;
    let mut dot2 = 0.0_f32;
    let mut dot3 = 0.0_f32;
    let mut na0 = 0.0_f32;
    let mut na1 = 0.0_f32;
    let mut na2 = 0.0_f32;
    let mut na3 = 0.0_f32;
    let mut nb0 = 0.0_f32;
    let mut nb1 = 0.0_f32;
    let mut nb2 = 0.0_f32;
    let mut nb3 = 0.0_f32;
    let a_chunks = a.chunks_exact(4);
    let b_chunks = b.chunks_exact(4);
    let a_rem = a_chunks.remainder();
    let b_rem = b_chunks.remainder();
    for (ac, bc) in a_chunks.zip(b_chunks) {
        dot0 += ac[0] * bc[0];
        dot1 += ac[1] * bc[1];
        dot2 += ac[2] * bc[2];
        dot3 += ac[3] * bc[3];
        na0 += ac[0] * ac[0];
        na1 += ac[1] * ac[1];
        na2 += ac[2] * ac[2];
        na3 += ac[3] * ac[3];
        nb0 += bc[0] * bc[0];
        nb1 += bc[1] * bc[1];
        nb2 += bc[2] * bc[2];
        nb3 += bc[3] * bc[3];
    }
    let mut dot = (dot0 + dot1) + (dot2 + dot3);
    let mut norm_a = (na0 + na1) + (na2 + na3);
    let mut norm_b = (nb0 + nb1) + (nb2 + nb3);
    for (&ai, &bi) in a_rem.iter().zip(b_rem.iter()) {
        dot += ai * bi;
        norm_a += ai * ai;
        norm_b += bi * bi;
    }
    let denominator = norm_a.sqrt() * norm_b.sqrt();
    if denominator == 0.0 {
        return 1.0; // undefined → maximum distance
    }
    1.0 - (dot / denominator)
}

/// Euclidean (L2) distance.
/// Range: [0, ∞) where 0 = identical.
#[inline]
fn euclidean_distance(a: &[f32], b: &[f32]) -> f32 {
    let mut s0 = 0.0_f32;
    let mut s1 = 0.0_f32;
    let mut s2 = 0.0_f32;
    let mut s3 = 0.0_f32;
    let mut s4 = 0.0_f32;
    let mut s5 = 0.0_f32;
    let mut s6 = 0.0_f32;
    let mut s7 = 0.0_f32;
    let a_chunks = a.chunks_exact(8);
    let b_chunks = b.chunks_exact(8);
    let a_rem = a_chunks.remainder();
    let b_rem = b_chunks.remainder();
    for (ac, bc) in a_chunks.zip(b_chunks) {
        let d0 = ac[0] - bc[0];
        let d1 = ac[1] - bc[1];
        let d2 = ac[2] - bc[2];
        let d3 = ac[3] - bc[3];
        let d4 = ac[4] - bc[4];
        let d5 = ac[5] - bc[5];
        let d6 = ac[6] - bc[6];
        let d7 = ac[7] - bc[7];
        s0 += d0 * d0;
        s1 += d1 * d1;
        s2 += d2 * d2;
        s3 += d3 * d3;
        s4 += d4 * d4;
        s5 += d5 * d5;
        s6 += d6 * d6;
        s7 += d7 * d7;
    }
    let mut sum = ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7));
    for (&ai, &bi) in a_rem.iter().zip(b_rem.iter()) {
        let diff = ai - bi;
        sum += diff * diff;
    }
    sum.sqrt()
}

/// Negative dot product distance (higher dot product = closer).
/// Range: (-∞, ∞) but normalized vectors give [−1, 1] mapped to [0, 2].
#[inline]
fn dot_product_distance(a: &[f32], b: &[f32]) -> f32 {
    -dot_product_slices(a, b) // negate so lower = closer
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vec_from(components: &[f32]) -> CanonicalVector {
        CanonicalVector::new(components.to_vec()).unwrap()
    }

    fn knn(
        query: &CanonicalVector,
        candidates: &[&CanonicalVector],
        metric: DistanceMetric,
        k: u32,
    ) -> Vec<ScoredCandidate> {
        exact_knn(query, candidates, metric, k).expect("equal dimensions")
    }

    #[test]
    fn exact_knn_returns_closest_by_cosine() {
        let query = vec_from(&[1.0, 0.0, 0.0]);
        let c1 = vec_from(&[1.0, 0.0, 0.0]); // identical
        let c2 = vec_from(&[0.0, 1.0, 0.0]); // orthogonal
        let c3 = vec_from(&[0.7, 0.7, 0.0]); // 45 degrees
        let candidates: Vec<&CanonicalVector> = vec![&c1, &c2, &c3];

        let results = knn(&query, &candidates, DistanceMetric::Cosine, 2);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].index, 0); // identical is closest
        assert_eq!(results[1].index, 2); // 45 degrees is next
    }

    #[test]
    fn exact_knn_returns_closest_by_euclidean() {
        let query = vec_from(&[0.0, 0.0]);
        let c1 = vec_from(&[1.0, 0.0]); // distance 1
        let c2 = vec_from(&[3.0, 4.0]); // distance 5
        let c3 = vec_from(&[0.5, 0.5]); // distance ~0.7
        let candidates: Vec<&CanonicalVector> = vec![&c1, &c2, &c3];

        let results = knn(&query, &candidates, DistanceMetric::Euclidean, 2);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].index, 2); // closest
        assert_eq!(results[1].index, 0); // next
    }

    #[test]
    fn exact_knn_returns_closest_by_dot_product() {
        let query = vec_from(&[1.0, 0.0]);
        let c1 = vec_from(&[2.0, 0.0]); // dot=2 → distance=-2
        let c2 = vec_from(&[0.5, 0.0]); // dot=0.5 → distance=-0.5
        let c3 = vec_from(&[-1.0, 0.0]); // dot=-1 → distance=1
        let candidates: Vec<&CanonicalVector> = vec![&c1, &c2, &c3];

        let results = knn(&query, &candidates, DistanceMetric::DotProduct, 2);
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].index, 0); // highest dot product = lowest distance
        assert_eq!(results[1].index, 1);
    }

    #[test]
    fn exact_knn_respects_k_bound() {
        let query = vec_from(&[1.0, 0.0]);
        let c1 = vec_from(&[1.0, 0.0]);
        let c2 = vec_from(&[0.9, 0.1]);
        let c3 = vec_from(&[0.8, 0.2]);
        let candidates: Vec<&CanonicalVector> = vec![&c1, &c2, &c3];

        let results = knn(&query, &candidates, DistanceMetric::Cosine, 1);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].index, 0);
    }

    #[test]
    fn exact_knn_handles_empty_candidates() {
        let query = vec_from(&[1.0, 0.0]);
        let candidates: Vec<&CanonicalVector> = vec![];
        let results = knn(&query, &candidates, DistanceMetric::Cosine, 10);
        assert!(results.is_empty());
    }

    #[test]
    fn exact_knn_handles_zero_k() {
        let query = vec_from(&[1.0, 0.0]);
        let c1 = vec_from(&[1.0, 0.0]);
        let candidates: Vec<&CanonicalVector> = vec![&c1];
        let results = knn(&query, &candidates, DistanceMetric::Cosine, 0);
        assert!(results.is_empty());
    }

    /// A dimension-mismatched candidate is a typed error, never a panic
    /// (previously `assert_eq!` panicked on runtime data).
    #[test]
    fn exact_knn_rejects_dimension_mismatch_as_a_typed_error() {
        let query = vec_from(&[1.0, 0.0, 0.0]);
        let good = vec_from(&[0.5, 0.5, 0.5]);
        let skewed = vec_from(&[1.0, 0.0]);
        let candidates: Vec<&CanonicalVector> = vec![&good, &skewed];
        let error = exact_knn(&query, &candidates, DistanceMetric::Cosine, 2)
            .expect_err("dimension skew must be a typed error");
        assert_eq!(
            error,
            NearestError::DimensionMismatch {
                query: 3,
                candidate: 2,
                index: 1,
            }
        );
    }

    #[test]
    fn cosine_distance_of_identical_vectors_is_zero() {
        let d = cosine_distance(&[1.0, 2.0, 3.0], &[1.0, 2.0, 3.0]);
        assert!(d.abs() < 1e-6);
    }

    #[test]
    fn euclidean_distance_of_identical_vectors_is_zero() {
        let d = euclidean_distance(&[1.0, 2.0, 3.0], &[1.0, 2.0, 3.0]);
        assert!(d.abs() < 1e-6);
    }

    /// Overflowed accumulations cannot poison the ranking under ANY metric:
    /// every non-finite distance — NaN, `+inf`, and `-inf` — is mapped to
    /// `+infinity` and sorts last; the comparator is a total order.
    ///
    /// One poisoned stored row (large finite components) against an ordinary
    /// query. Per metric, the overflow before sanitization differs:
    /// - Cosine: `inf / inf = NaN`
    /// - Euclidean: `+inf`
    /// - DotProduct: `-inf` — the case an `is_nan()`-only sanitizer misses,
    ///   which let the overflow row deterministically seize rank 0.
    #[test]
    fn non_finite_distances_sort_last_deterministically_for_every_metric() {
        // Both query components are nonzero so the poisoned row's product
        // terms accumulate MAX + MAX and overflow under every metric.
        let query = vec_from(&[1.0, 1.0]);
        let near = vec_from(&[1.0, 0.1]);
        let far = vec_from(&[0.0, 1.0]);
        let poisoned = vec_from(&[f32::MAX, f32::MAX]);
        let candidates: Vec<&CanonicalVector> = vec![&poisoned, &near, &far];

        for metric in [
            DistanceMetric::Cosine,
            DistanceMetric::Euclidean,
            DistanceMetric::DotProduct,
        ] {
            let results = knn(&query, &candidates, metric, 3);
            assert_eq!(results.len(), 3, "{metric}: all candidates returned");
            assert!(
                results.iter().all(|scored| !scored.distance.is_nan()),
                "{metric}: no NaN survives sanitization"
            );
            // The clean rows keep their true relative order at the top.
            assert_eq!(results[0].index, 1, "{metric}: near row ranks first");
            assert_eq!(results[1].index, 2, "{metric}: far row ranks second");
            // The poisoned row sorts LAST as +infinity — never rank 0.
            assert_eq!(
                results[2].index, 0,
                "{metric}: the overflow row must sort last, never seize rank 0"
            );
            assert_eq!(results[2].distance, f32::INFINITY);
        }
    }

    /// The DotProduct overflow really is negative before sanitization: this
    /// pins the direction so the `is_finite` guard cannot regress to
    /// `is_nan` (under which `-inf` passes through and ranks first).
    #[test]
    fn dot_product_overflow_is_negative_infinity_before_sanitization() {
        let raw = dot_product_distance(&[1.0, 1.0], &[f32::MAX, f32::MAX]);
        assert_eq!(raw, f32::NEG_INFINITY);
    }

    /// Candidate-set exclusion at the `exact_knn` boundary, with the
    /// k-discriminating case: at `k = 2` over {excluded-nearest, a, b} the
    /// filtered run must return BOTH remaining candidates. A
    /// filter-after-ranking implementation (rank all three, then drop the
    /// excluded row) returns only one row here — this test reds it. The
    /// engine-level proof over predicates lives in
    /// `tests/projection_semantics.rs`.
    #[test]
    fn excluding_the_nearest_candidate_before_ranking_fills_k_from_the_rest() {
        let query = vec_from(&[1.0, 0.0, 0.0]);
        let excluded_nearest = vec_from(&[1.0, 0.0, 0.0]);
        let a = vec_from(&[0.7, 0.7, 0.0]);
        let b = vec_from(&[0.0, 1.0, 0.0]);

        let unfiltered: Vec<&CanonicalVector> = vec![&excluded_nearest, &a, &b];
        let filtered: Vec<&CanonicalVector> = vec![&a, &b];

        let ranked_then_dropped: Vec<ScoredCandidate> =
            knn(&query, &unfiltered, DistanceMetric::Cosine, 2)
                .into_iter()
                .filter(|scored| scored.index != 0)
                .collect();
        let filtered_then_ranked = knn(&query, &filtered, DistanceMetric::Cosine, 2);

        // The order swap is observable: filter-after-rank starves the result.
        assert_eq!(ranked_then_dropped.len(), 1);
        assert_eq!(filtered_then_ranked.len(), 2);
        assert!(filtered_then_ranked[0].distance < filtered_then_ranked[1].distance);
    }
}
