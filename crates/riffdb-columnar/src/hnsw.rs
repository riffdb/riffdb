//! Deterministic bounded first-party HNSW for one admitted organization set.
//!
//! The graph is built only after organization scoping, scalar predicates, and
//! principal-policy admission. Consequently its entry point and topology are
//! functions solely of rows authorized for this exact query; another tenant
//! or a denied row cannot shape traversal.

#![forbid(unsafe_code)]

use riffdb_types::{CanonicalVector, DistanceMetric};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use crate::nearest::{NearestError, ScoredCandidate, compute_distance};

const MAX_LEVEL: usize = 8;
const MAX_NEIGHBORS: usize = 16;
/// Largest capacity any neighbour list ever holds: a full list plus the one
/// back-edge that triggers pruning. Lists grow only through
/// [`push_neighbor`] and are pruned in place, so this bounds both the build's
/// peak and the retained graph.
const MAX_NEIGHBOR_CAPACITY: usize = MAX_NEIGHBORS + 1;
const EF_CONSTRUCTION: usize = 64;
const LARGE_SHARD_EF_CONSTRUCTION: usize = 48;
const MAX_EF_SEARCH: usize = 512;
const LARGE_SHARD_THRESHOLD: usize = 2_048;

struct VisitedMarks {
    marks: Vec<u32>,
    epoch: u32,
}

impl VisitedMarks {
    fn new(capacity: usize) -> Self {
        Self {
            marks: vec![0; capacity],
            epoch: 0,
        }
    }

    fn next_epoch(&mut self, len: usize) -> u32 {
        if self.marks.len() < len {
            self.marks.resize(len, 0);
        }
        self.epoch = self.epoch.wrapping_add(1);
        if self.epoch == 0 {
            self.marks.fill(0);
            self.epoch = 1;
        }
        self.epoch
    }
}

/// Maximum rows stored in a single HNSW shard (`ADR-0339`).
pub const MAX_HNSW_SHARD_ROWS: usize = 65_536;
/// Maximum HNSW shards per organization partition (`ADR-0339`).
pub const MAX_HNSW_SEGMENTS_PER_PARTITION: usize = 16;
/// Maximum per-organization rows indexed by [`PartitionedHnswIndex`] (`1,048,576`, `ADR-0339`).
pub const MAX_PARTITIONED_HNSW_ROWS: usize = MAX_HNSW_SHARD_ROWS * MAX_HNSW_SEGMENTS_PER_PARTITION;

#[derive(Clone, Debug)]
struct RankedCandidate(ScoredCandidate);

impl PartialEq for RankedCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for RankedCandidate {}
impl PartialOrd for RankedCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for RankedCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .distance
            .total_cmp(&other.0.distance)
            .then_with(|| self.0.index.cmp(&other.0.index))
    }
}

#[derive(Clone, Debug)]
struct Node {
    neighbors: Vec<Vec<usize>>,
}

/// Bounded graph statistics used by acceptance and safe observability.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct BuildStats {
    pub(crate) node_count: usize,
    pub(crate) edge_count: usize,
    pub(crate) maximum_level: usize,
}

/// Deterministic HNSW graph over a caller-retained vector slice.
pub(crate) struct HnswIndex {
    nodes: Vec<Node>,
    entry: usize,
    maximum_level: usize,
    metric: DistanceMetric,
}

impl HnswIndex {
    #[cfg(test)]
    pub(crate) fn build(
        vectors: &[&CanonicalVector],
        metric: DistanceMetric,
    ) -> Result<Self, NearestError> {
        Self::build_while(vectors, metric, || true).map(|index| index.expect("uncancelled build"))
    }

    pub(crate) fn build_while(
        vectors: &[&CanonicalVector],
        metric: DistanceMetric,
        mut retain: impl FnMut() -> bool,
    ) -> Result<Option<Self>, NearestError> {
        let Some(first) = vectors.first() else {
            return Ok(Some(Self {
                nodes: Vec::new(),
                entry: 0,
                maximum_level: 0,
                metric,
            }));
        };
        for (index, vector) in vectors.iter().enumerate() {
            if vector.dimension() != first.dimension() {
                return Err(NearestError::DimensionMismatch {
                    query: first.dimension(),
                    candidate: vector.dimension(),
                    index,
                });
            }
        }

        let mut index = Self {
            nodes: Vec::with_capacity(vectors.len()),
            entry: 0,
            maximum_level: 0,
            metric,
        };
        let ef_construction = if vectors.len() > LARGE_SHARD_THRESHOLD {
            LARGE_SHARD_EF_CONSTRUCTION
        } else {
            EF_CONSTRUCTION
        };
        let mut visited = VisitedMarks::new(vectors.len());
        for node_index in 0..vectors.len() {
            if !retain() {
                return Ok(None);
            }
            index.insert(node_index, vectors, ef_construction, &mut visited);
        }
        Ok(Some(index))
    }

    #[cfg(test)]
    pub(crate) fn retained_buffer_allocations(&self) -> usize {
        usize::from(self.nodes.capacity() != 0)
            + self
                .nodes
                .iter()
                .map(|node| {
                    usize::from(node.neighbors.capacity() != 0)
                        + node
                            .neighbors
                            .iter()
                            .filter(|neighbors| neighbors.capacity() != 0)
                            .count()
                })
                .sum::<usize>()
    }

    /// Upper bound on the heap bytes a graph over `rows` vectors holds at any
    /// point of its build and afterwards.
    ///
    /// Derived from the types: the node table is allocated once at `rows`
    /// entries, each node owns exactly one list header per layer it occupies
    /// (levels are a pure function of the node index), and no list's capacity
    /// exceeds [`MAX_NEIGHBOR_CAPACITY`]. Strictly increasing in `rows`.
    pub(crate) fn retained_bytes_upper_bound(rows: usize) -> Option<usize> {
        let layer_bytes = size_of::<Vec<usize>>()
            .checked_add(MAX_NEIGHBOR_CAPACITY.checked_mul(size_of::<usize>())?)?;
        let mut layers = 0_usize;
        for node_index in 0..rows {
            layers = layers.checked_add(deterministic_level(node_index) + 1)?;
        }
        rows.checked_mul(size_of::<Node>())?
            .checked_add(layers.checked_mul(layer_bytes)?)
    }

    /// Heap bytes this graph holds, measured from buffer capacities.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.nodes.capacity() * size_of::<Node>()
            + self
                .nodes
                .iter()
                .map(|node| {
                    node.neighbors.capacity() * size_of::<Vec<usize>>()
                        + node
                            .neighbors
                            .iter()
                            .map(|neighbors| neighbors.capacity() * size_of::<usize>())
                            .sum::<usize>()
                })
                .sum::<usize>()
    }

    fn insert(
        &mut self,
        node_index: usize,
        vectors: &[&CanonicalVector],
        ef_construction: usize,
        visited: &mut VisitedMarks,
    ) {
        let level = deterministic_level(node_index);
        self.nodes.push(Node {
            neighbors: (0..=level).map(|_| Vec::new()).collect(),
        });
        if node_index == 0 {
            self.entry = 0;
            self.maximum_level = level;
            return;
        }

        let mut entry = self.entry;
        for layer in ((level + 1)..=self.maximum_level).rev() {
            entry = self.greedy_closest(vectors[node_index], vectors, entry, layer);
        }
        for layer in (0..=level.min(self.maximum_level)).rev() {
            let candidates = self.search_layer_with_marks(
                vectors[node_index],
                vectors,
                entry,
                layer,
                ef_construction,
                node_index,
                visited,
            );
            let selected = candidates
                .iter()
                .take(MAX_NEIGHBORS)
                .map(|candidate| candidate.index)
                .collect::<Vec<_>>();
            self.nodes[node_index].neighbors[layer] = selected.clone();
            for neighbor in selected {
                push_neighbor(&mut self.nodes[neighbor].neighbors[layer], node_index);
                self.prune_neighbors(neighbor, layer, vectors);
            }
            if let Some(best) = candidates.first() {
                entry = best.index;
            }
        }
        if level > self.maximum_level {
            self.entry = node_index;
            self.maximum_level = level;
        }
    }

    fn prune_neighbors(&mut self, node: usize, layer: usize, vectors: &[&CanonicalVector]) {
        if self.nodes[node].neighbors[layer].len() <= MAX_NEIGHBORS {
            return;
        }
        let mut scored = self.nodes[node].neighbors[layer]
            .iter()
            .map(|&index| {
                RankedCandidate(ScoredCandidate {
                    index,
                    distance: compute_distance(
                        vectors[node].components(),
                        vectors[index].components(),
                        self.metric,
                    ),
                })
            })
            .collect::<Vec<_>>();
        scored.sort_unstable();
        scored.truncate(MAX_NEIGHBORS);
        // Rewrite the list in its own buffer. Collecting the scored candidates
        // into a new list would reuse their wider allocation and leave twice
        // the capacity behind every pruned list.
        let neighbors = &mut self.nodes[node].neighbors[layer];
        neighbors.clear();
        neighbors.extend(scored.into_iter().map(|candidate| candidate.0.index));
    }

    fn greedy_closest(
        &self,
        query: &CanonicalVector,
        vectors: &[&CanonicalVector],
        mut current: usize,
        layer: usize,
    ) -> usize {
        let mut current_distance = compute_distance(
            query.components(),
            vectors[current].components(),
            self.metric,
        );
        loop {
            let mut improved = false;
            if let Some(neighbors) = self.nodes[current].neighbors.get(layer) {
                for neighbor in neighbors {
                    let distance = compute_distance(
                        query.components(),
                        vectors[*neighbor].components(),
                        self.metric,
                    );
                    if distance.total_cmp(&current_distance).is_lt()
                        || (distance == current_distance && *neighbor < current)
                    {
                        current = *neighbor;
                        current_distance = distance;
                        improved = true;
                    }
                }
            }
            if !improved {
                return current;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn search_layer_with_marks(
        &self,
        query: &CanonicalVector,
        vectors: &[&CanonicalVector],
        entry: usize,
        layer: usize,
        ef: usize,
        node_limit: usize,
        visited: &mut VisitedMarks,
    ) -> Vec<ScoredCandidate> {
        if entry >= node_limit {
            return Vec::new();
        }
        let capacity = ef.min(node_limit);
        if capacity == 0 {
            return Vec::new();
        }
        let epoch = visited.next_epoch(node_limit);
        visited.marks[entry] = epoch;
        let first = RankedCandidate(ScoredCandidate {
            index: entry,
            distance: compute_distance(
                query.components(),
                vectors[entry].components(),
                self.metric,
            ),
        });
        let mut pending = BinaryHeap::from([Reverse(first.clone())]);
        let mut nearest = BinaryHeap::from([first]);
        for _ in 0..capacity {
            let Some(Reverse(candidate)) = pending.pop() else {
                break;
            };
            if let Some(neighbors) = self.nodes[candidate.0.index].neighbors.get(layer) {
                for neighbor in neighbors {
                    if *neighbor >= node_limit || visited.marks[*neighbor] == epoch {
                        continue;
                    }
                    visited.marks[*neighbor] = epoch;
                    let scored = RankedCandidate(ScoredCandidate {
                        index: *neighbor,
                        distance: compute_distance(
                            query.components(),
                            vectors[*neighbor].components(),
                            self.metric,
                        ),
                    });
                    pending.push(Reverse(scored.clone()));
                    if nearest.len() < capacity {
                        nearest.push(scored);
                    } else if let Some(mut worst) = nearest.peek_mut()
                        && scored < *worst
                    {
                        *worst = scored;
                    }
                }
            }
        }
        nearest
            .into_sorted_vec()
            .into_iter()
            .map(|candidate| candidate.0)
            .collect()
    }

    fn search_layer(
        &self,
        query: &CanonicalVector,
        vectors: &[&CanonicalVector],
        entry: usize,
        layer: usize,
        ef: usize,
        node_limit: usize,
    ) -> Vec<ScoredCandidate> {
        let mut visited = vec![false; node_limit];
        if entry >= node_limit {
            return Vec::new();
        }
        let capacity = ef.min(node_limit);
        if capacity == 0 {
            return Vec::new();
        }
        visited[entry] = true;
        let first = RankedCandidate(ScoredCandidate {
            index: entry,
            distance: compute_distance(
                query.components(),
                vectors[entry].components(),
                self.metric,
            ),
        });
        let mut pending = BinaryHeap::from([Reverse(first.clone())]);
        let mut nearest = BinaryHeap::from([first]);
        // Preserve the existing fixed expansion budget and discovery semantics:
        // frontier entries are not discarded when they leave the best-result set.
        for _ in 0..capacity {
            let Some(Reverse(candidate)) = pending.pop() else {
                break;
            };
            if let Some(neighbors) = self.nodes[candidate.0.index].neighbors.get(layer) {
                for neighbor in neighbors {
                    if *neighbor >= node_limit || visited[*neighbor] {
                        continue;
                    }
                    visited[*neighbor] = true;
                    let scored = RankedCandidate(ScoredCandidate {
                        index: *neighbor,
                        distance: compute_distance(
                            query.components(),
                            vectors[*neighbor].components(),
                            self.metric,
                        ),
                    });
                    pending.push(Reverse(scored.clone()));
                    if nearest.len() < capacity {
                        nearest.push(scored);
                    } else if let Some(mut worst) = nearest.peek_mut()
                        && scored < *worst
                    {
                        *worst = scored;
                    }
                }
            }
        }
        nearest
            .into_sorted_vec()
            .into_iter()
            .map(|candidate| candidate.0)
            .collect()
    }

    #[cfg(test)]
    fn reference_search_layer(
        &self,
        query: &CanonicalVector,
        vectors: &[&CanonicalVector],
        entry: usize,
        layer: usize,
        ef: usize,
        node_limit: usize,
    ) -> Vec<ScoredCandidate> {
        let mut visited = vec![false; node_limit];
        let mut discovered = Vec::new();
        if entry >= node_limit {
            return discovered;
        }
        visited[entry] = true;
        discovered.push(ScoredCandidate {
            index: entry,
            distance: compute_distance(
                query.components(),
                vectors[entry].components(),
                self.metric,
            ),
        });
        let mut expanded = vec![false; node_limit];
        for _ in 0..ef.min(node_limit) {
            let Some((position, candidate)) = discovered
                .iter()
                .enumerate()
                .filter(|(_, candidate)| !expanded[candidate.index])
                .min_by(|(_, left), (_, right)| {
                    left.distance
                        .total_cmp(&right.distance)
                        .then_with(|| left.index.cmp(&right.index))
                })
                .map(|(position, candidate)| (position, candidate.index))
            else {
                break;
            };
            let _ = position;
            expanded[candidate] = true;
            if let Some(neighbors) = self.nodes[candidate].neighbors.get(layer) {
                for neighbor in neighbors {
                    if *neighbor >= node_limit || visited[*neighbor] {
                        continue;
                    }
                    visited[*neighbor] = true;
                    discovered.push(ScoredCandidate {
                        index: *neighbor,
                        distance: compute_distance(
                            query.components(),
                            vectors[*neighbor].components(),
                            self.metric,
                        ),
                    });
                }
            }
        }
        discovered.sort_by(|left, right| {
            left.distance
                .total_cmp(&right.distance)
                .then_with(|| left.index.cmp(&right.index))
        });
        discovered.truncate(ef.min(node_limit));
        discovered
    }

    pub(crate) fn search(
        &self,
        query: &CanonicalVector,
        vectors: &[&CanonicalVector],
        k: u32,
        recall_target_bps: u32,
    ) -> Result<Vec<ScoredCandidate>, NearestError> {
        if self.nodes.is_empty() || k == 0 {
            return Ok(Vec::new());
        }
        if query.dimension() != vectors[0].dimension() {
            return Err(NearestError::DimensionMismatch {
                query: query.dimension(),
                candidate: vectors[0].dimension(),
                index: 0,
            });
        }
        let mut entry = self.entry;
        for layer in (1..=self.maximum_level).rev() {
            entry = self.greedy_closest(query, vectors, entry, layer);
        }
        let quality_ef = vectors
            .len()
            .saturating_mul(recall_target_bps as usize)
            .div_ceil(10_000);
        let ef = quality_ef
            .max(k as usize * 8)
            .clamp(32, MAX_EF_SEARCH)
            .min(vectors.len());
        let mut result = self.search_layer(query, vectors, entry, 0, ef, vectors.len());
        result.truncate(k as usize);
        Ok(result)
    }

    pub(crate) fn stats(&self) -> BuildStats {
        BuildStats {
            node_count: self.nodes.len(),
            edge_count: self
                .nodes
                .iter()
                .flat_map(|node| &node.neighbors)
                .map(Vec::len)
                .sum(),
            maximum_level: self.maximum_level,
        }
    }
}

/// Multi-segment partitioned HNSW index over up to [`MAX_HNSW_SEGMENTS_PER_PARTITION`]
/// bounded shards of at most [`MAX_HNSW_SHARD_ROWS`] vectors each (`ADR-0339`).
pub struct PartitionedHnswIndex {
    first_shard: HnswIndex,
    first_len: usize,
    extra_shards: Vec<(usize, usize, HnswIndex)>,
}

impl PartitionedHnswIndex {
    /// Builds a partitioned HNSW index over `vectors`, splitting into shards of at most `MAX_HNSW_SHARD_ROWS`.
    pub fn build(
        vectors: &[&CanonicalVector],
        metric: DistanceMetric,
    ) -> Result<Self, NearestError> {
        Self::build_while(vectors, metric, || true).map(|index| index.expect("uncancelled build"))
    }

    pub(crate) fn build_while(
        vectors: &[&CanonicalVector],
        metric: DistanceMetric,
        mut retain: impl FnMut() -> bool,
    ) -> Result<Option<Self>, NearestError> {
        if vectors.len() <= MAX_HNSW_SHARD_ROWS {
            let Some(first_shard) = HnswIndex::build_while(vectors, metric, &mut retain)? else {
                return Ok(None);
            };
            return Ok(Some(Self {
                first_shard,
                first_len: vectors.len(),
                extra_shards: Vec::new(),
            }));
        }
        let first_slice = &vectors[..MAX_HNSW_SHARD_ROWS];
        let Some(first_shard) = HnswIndex::build_while(first_slice, metric, &mut retain)? else {
            return Ok(None);
        };
        let remaining = &vectors[MAX_HNSW_SHARD_ROWS..];
        let extra_count = remaining
            .len()
            .div_ceil(MAX_HNSW_SHARD_ROWS)
            .min(MAX_HNSW_SEGMENTS_PER_PARTITION.saturating_sub(1));
        let mut extra_shards = Vec::with_capacity(extra_count);
        for chunk_idx in 0..extra_count {
            let start = MAX_HNSW_SHARD_ROWS + chunk_idx * MAX_HNSW_SHARD_ROWS;
            let end = (start + MAX_HNSW_SHARD_ROWS).min(vectors.len());
            if start >= end {
                break;
            }
            let Some(shard) = HnswIndex::build_while(&vectors[start..end], metric, &mut retain)?
            else {
                return Ok(None);
            };
            extra_shards.push((start, end, shard));
        }
        Ok(Some(Self {
            first_shard,
            first_len: MAX_HNSW_SHARD_ROWS,
            extra_shards,
        }))
    }

    /// Number of HNSW shards in this partitioned index (`1..=MAX_HNSW_SEGMENTS_PER_PARTITION`).
    #[must_use]
    pub fn shard_count(&self) -> usize {
        if self.first_len == 0 {
            0
        } else {
            1 + self.extra_shards.len()
        }
    }

    #[cfg(test)]
    pub(crate) fn retained_buffer_allocations(&self) -> usize {
        self.first_shard.retained_buffer_allocations()
            + usize::from(self.extra_shards.capacity() != 0)
            + self
                .extra_shards
                .iter()
                .map(|(_, _, shard)| shard.retained_buffer_allocations())
                .sum::<usize>()
    }

    /// Upper bound on the heap bytes an index over `rows` vectors holds at
    /// any point of its build and afterwards: every shard's graph plus the
    /// shard table. Strictly increasing in `rows`; `None` on overflow.
    pub(crate) fn retained_bytes_upper_bound(rows: usize) -> Option<usize> {
        let full_shards = rows / MAX_HNSW_SHARD_ROWS;
        let mut bytes = HnswIndex::retained_bytes_upper_bound(rows % MAX_HNSW_SHARD_ROWS)?;
        if full_shards != 0 {
            bytes = bytes.checked_add(
                HnswIndex::retained_bytes_upper_bound(MAX_HNSW_SHARD_ROWS)?
                    .checked_mul(full_shards)?,
            )?;
        }
        bytes.checked_add(MAX_HNSW_SEGMENTS_PER_PARTITION.checked_mul(size_of::<(
            usize,
            usize,
            HnswIndex,
        )>())?)
    }

    /// Upper bound on the scratch bytes one build over `rows` vectors holds
    /// beside the graph: the visited marks of the shard under construction
    /// and the per-insert candidate buffers. Non-decreasing in `rows`.
    pub(crate) fn build_scratch_bytes_upper_bound(rows: usize) -> Option<usize> {
        // Per insert and layer: the frontier heap receives the entry plus at
        // most one candidate per neighbour of each of `EF_CONSTRUCTION`
        // expansions, the result heap at most `EF_CONSTRUCTION` (and is then
        // sorted in place); doubling growth at most doubles either. Pruning
        // scores one over-full list, and selection copies one full list.
        let frontier = EF_CONSTRUCTION
            .checked_mul(MAX_NEIGHBORS)?
            .checked_add(1)?
            .checked_mul(2)?;
        let candidates = frontier
            .checked_add(EF_CONSTRUCTION.checked_mul(2)?)?
            .checked_add(MAX_NEIGHBOR_CAPACITY)?
            .checked_mul(size_of::<RankedCandidate>())?;
        rows.min(MAX_HNSW_SHARD_ROWS)
            .checked_mul(size_of::<u32>())?
            .checked_add(candidates)?
            .checked_add(MAX_NEIGHBORS.checked_mul(size_of::<usize>())?)
    }

    /// Heap bytes this index holds, measured from buffer capacities.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.first_shard.retained_bytes()
            + self.extra_shards.capacity() * size_of::<(usize, usize, HnswIndex)>()
            + self
                .extra_shards
                .iter()
                .map(|(_, _, shard)| shard.retained_bytes())
                .sum::<usize>()
    }

    pub(crate) fn search(
        &self,
        query: &CanonicalVector,
        vectors: &[&CanonicalVector],
        k: u32,
        recall_target_bps: u32,
    ) -> Result<Vec<ScoredCandidate>, NearestError> {
        if self.extra_shards.is_empty() {
            return self
                .first_shard
                .search(query, vectors, k, recall_target_bps);
        }
        let first_end = self.first_len.min(vectors.len());
        let mut merged =
            self.first_shard
                .search(query, &vectors[..first_end], k, recall_target_bps)?;
        for (start, end, shard) in &self.extra_shards {
            let bounded_end = (*end).min(vectors.len());
            if *start >= bounded_end {
                continue;
            }
            let shard_hits =
                shard.search(query, &vectors[*start..bounded_end], k, recall_target_bps)?;
            for mut hit in shard_hits {
                hit.index = hit.index.saturating_add(*start);
                merged.push(hit);
            }
        }
        merged.sort_by(|left, right| {
            left.distance
                .total_cmp(&right.distance)
                .then_with(|| left.index.cmp(&right.index))
        });
        merged.truncate(k as usize);
        Ok(merged)
    }

    pub(crate) fn stats(&self) -> BuildStats {
        let mut acc = self.first_shard.stats();
        for (_, _, shard) in &self.extra_shards {
            let s = shard.stats();
            acc.node_count = acc.node_count.saturating_add(s.node_count);
            acc.edge_count = acc.edge_count.saturating_add(s.edge_count);
            acc.maximum_level = acc.maximum_level.max(s.maximum_level);
        }
        acc
    }
}

/// Appends one back-edge, growing the list by doubling but never beyond
/// [`MAX_NEIGHBOR_CAPACITY`].
fn push_neighbor(neighbors: &mut Vec<usize>, node_index: usize) {
    if neighbors.len() == neighbors.capacity() {
        let target = neighbors
            .capacity()
            .saturating_mul(2)
            .clamp(4, MAX_NEIGHBOR_CAPACITY)
            .max(neighbors.len() + 1);
        neighbors.reserve_exact(target - neighbors.len());
    }
    neighbors.push(node_index);
}

fn deterministic_level(index: usize) -> usize {
    let mut value = (index as u64).wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^= value >> 31;
    ((value.trailing_zeros() as usize) / 2).min(MAX_LEVEL)
}

#[cfg(test)]
mod tests {
    use rand::{Rng, SeedableRng, rngs::StdRng};

    use super::*;
    use crate::nearest::exact_knn;

    const RECALL_TARGET_BPS: u32 = 9_500;

    fn random_vector(rng: &mut StdRng, dimension: usize) -> CanonicalVector {
        CanonicalVector::new(
            (0..dimension)
                .map(|_| rng.gen_range(-1.0_f32..1.0_f32))
                .collect(),
        )
        .expect("bounded finite vector")
    }

    fn recall_bps(approximate: &[ScoredCandidate], exact: &[ScoredCandidate]) -> u32 {
        if exact.is_empty() {
            return 10_000;
        }
        let overlap = approximate
            .iter()
            .filter(|candidate| exact.iter().any(|item| item.index == candidate.index))
            .count();
        u32::try_from(overlap * 10_000 / exact.len()).expect("recall is bounded")
    }

    // req: VEC-006, VEC-007
    #[test]
    fn heap_traversal_preserves_fixed_budget_discovery_and_ties() {
        let mut rng = StdRng::seed_from_u64(0x5940_beef);
        let mut vectors = (0..96)
            .map(|_| random_vector(&mut rng, 8))
            .collect::<Vec<_>>();
        vectors.extend(std::iter::repeat_n(vectors[0].clone(), 16));
        let refs = vectors.iter().collect::<Vec<_>>();
        for metric in [
            DistanceMetric::Euclidean,
            DistanceMetric::Cosine,
            DistanceMetric::DotProduct,
        ] {
            let index = HnswIndex::build(&refs, metric).unwrap();
            for ef in [0, 1, 2, 12, 64, 112] {
                for entry in [0, 12, 100, 112] {
                    let actual = index.search_layer(&vectors[0], &refs, entry, 0, ef, refs.len());
                    let expected =
                        index.reference_search_layer(&vectors[0], &refs, entry, 0, ef, refs.len());
                    assert_eq!(
                        actual
                            .iter()
                            .map(|v| (v.index, v.distance.to_bits()))
                            .collect::<Vec<_>>(),
                        expected
                            .iter()
                            .map(|v| (v.index, v.distance.to_bits()))
                            .collect::<Vec<_>>()
                    );
                }
            }
        }
    }

    #[test]
    fn randomized_histories_meet_declared_recall_against_exact_at_matched_frontiers() {
        let mut rng = StdRng::seed_from_u64(0x5940_9500);
        let mut vectors = Vec::new();

        for frontier in 1..=8 {
            vectors.extend((0..48).map(|_| random_vector(&mut rng, 12)));
            let candidates = vectors.iter().collect::<Vec<_>>();
            let index = HnswIndex::build(&candidates, DistanceMetric::Euclidean)
                .expect("uniform dimensions");

            for probe in 0..12 {
                let query = random_vector(&mut rng, 12);
                let exact = exact_knn(&query, &candidates, DistanceMetric::Euclidean, 20)
                    .expect("exact reference");
                let approximate = index
                    .search(&query, &candidates, 20, RECALL_TARGET_BPS)
                    .expect("approximate search");
                assert!(
                    recall_bps(&approximate, &exact) >= RECALL_TARGET_BPS,
                    "frontier {frontier}, probe {probe} fell below declared recall"
                );
            }
        }
    }

    #[test]
    fn maintenance_rebuild_at_a_frozen_frontier_preserves_recall_and_statistics() {
        let mut rng = StdRng::seed_from_u64(0x5940_cafe);
        let vectors = (0..384)
            .map(|_| random_vector(&mut rng, 16))
            .collect::<Vec<_>>();
        let candidates = vectors.iter().collect::<Vec<_>>();
        let before = HnswIndex::build(&candidates, DistanceMetric::Cosine).expect("before");
        let after = HnswIndex::build(&candidates, DistanceMetric::Cosine).expect("after");
        assert_eq!(before.stats(), after.stats());

        for probe in 0..32 {
            let query = random_vector(&mut rng, 16);
            let exact = exact_knn(&query, &candidates, DistanceMetric::Cosine, 10)
                .expect("exact reference");
            let old_result = before
                .search(&query, &candidates, 10, RECALL_TARGET_BPS)
                .expect("old graph");
            let rebuilt_result = after
                .search(&query, &candidates, 10, RECALL_TARGET_BPS)
                .expect("rebuilt graph");
            assert_eq!(
                old_result.iter().map(|item| item.index).collect::<Vec<_>>(),
                rebuilt_result
                    .iter()
                    .map(|item| item.index)
                    .collect::<Vec<_>>(),
                "probe {probe}: deterministic rebuild changed result shape"
            );
            assert!(
                recall_bps(&rebuilt_result, &exact) >= RECALL_TARGET_BPS,
                "probe {probe}: rebuilt graph regressed below the declared recall"
            );
        }
    }

    // req: VEC-004, VEC-008, VEC-010, VEC-011
    #[test]
    fn partitioned_hnsw_scales_beyond_65536_rows_and_enforces_lag_and_age_staleness() {
        use crate::outcome::VectorStalenessThresholdsV1;

        let total_rows = MAX_HNSW_SHARD_ROWS + 64; // 65,600 rows across 2 shards
        let mut vectors = Vec::with_capacity(total_rows);
        for idx in 0..total_rows {
            let bucket = (idx % 16) as f32;
            let fine = ((idx / 16) % 256) as f32 * 0.001;
            vectors.push(
                CanonicalVector::new(vec![
                    bucket + fine,
                    16.0 - bucket + fine,
                    (idx % 7) as f32 * 0.1,
                    1.0,
                ])
                .expect("finite vector"),
            );
        }
        // Plant an exact needle in shard 2 (at index 65,580)
        let target_idx = MAX_HNSW_SHARD_ROWS + 44;
        let needle = CanonicalVector::new(vec![4.5, 11.5, 0.25, 1.0]).expect("needle");
        vectors[target_idx] = needle.clone();

        let refs = vectors.iter().collect::<Vec<_>>();
        let index = PartitionedHnswIndex::build(&refs, DistanceMetric::Euclidean)
            .expect("partitioned HNSW build succeeds beyond 65,536 rows");
        assert_eq!(index.shard_count(), 2);
        assert_eq!(index.stats().node_count, total_rows);

        let hits = index
            .search(&needle, &refs, 10, RECALL_TARGET_BPS)
            .expect("partitioned HNSW search succeeds");
        assert_eq!(hits.len(), 10);
        assert_eq!(hits[0].index, target_idx);
        assert_eq!(hits[0].distance, 0.0);

        // Verify commit-lag and wall-clock age staleness thresholds alongside entity count
        let thresholds = VectorStalenessThresholdsV1 {
            stale_entity_threshold: 10,
            max_lag_commits: Some(5),
            max_lag_ms: Some(250),
        };
        assert!(thresholds.is_satisfied(10, 5, 250));
        assert!(
            !thresholds.is_satisfied(11, 5, 250),
            "stale entity count breach must reject"
        );
        assert!(
            !thresholds.is_satisfied(0, 6, 100),
            "commit-lag breach must reject"
        );
        assert!(
            !thresholds.is_satisfied(0, 2, 251),
            "wall-clock age lag breach must reject"
        );
    }

    #[test]
    fn neighbor_list_capacity_never_exceeds_the_reserved_bound() {
        let mut rng = StdRng::seed_from_u64(0x13);
        for rows in [1_usize, 16, 17, 18, 300, 3_000] {
            let vectors = (0..rows)
                .map(|_| random_vector(&mut rng, 4))
                .collect::<Vec<_>>();
            let refs = vectors.iter().collect::<Vec<_>>();
            let index = HnswIndex::build(&refs, DistanceMetric::Euclidean).unwrap();
            assert_eq!(index.nodes.capacity(), rows);
            for (node_index, node) in index.nodes.iter().enumerate() {
                assert_eq!(
                    node.neighbors.capacity(),
                    deterministic_level(node_index) + 1
                );
                for layer in &node.neighbors {
                    assert!(layer.len() <= MAX_NEIGHBORS);
                    assert!(
                        layer.capacity() <= MAX_NEIGHBOR_CAPACITY,
                        "{rows} rows: list capacity {} exceeds {MAX_NEIGHBOR_CAPACITY}",
                        layer.capacity()
                    );
                }
            }
            let bound = HnswIndex::retained_bytes_upper_bound(rows).unwrap();
            assert!(index.retained_bytes() <= bound);
            assert!(bound > HnswIndex::retained_bytes_upper_bound(rows - 1).unwrap());
        }
    }

    #[test]
    fn large_shard_hnsw_keeps_bounded_node_degree_without_star_hubs() {
        let count = LARGE_SHARD_THRESHOLD + 64;
        let vectors = (0..count)
            .map(|i| {
                let x = (i % 64) as f32 / 64.0;
                let y = (i / 64) as f32 / 64.0;
                CanonicalVector::new(vec![x, y, (x * y) + 0.1, 1.0]).expect("vector")
            })
            .collect::<Vec<_>>();
        let refs = vectors.iter().collect::<Vec<_>>();
        let index = HnswIndex::build(&refs, DistanceMetric::Euclidean).expect("large shard build");
        for node in &index.nodes {
            for layer in &node.neighbors {
                assert!(
                    layer.len() <= MAX_NEIGHBORS,
                    "node degree {} exceeded MAX_NEIGHBORS ({})",
                    layer.len(),
                    MAX_NEIGHBORS
                );
            }
        }
    }

    #[test]
    fn large_shard_hnsw_achieves_recall_target_above_threshold() {
        let count = LARGE_SHARD_THRESHOLD + 452; // 2,500 vectors (> LARGE_SHARD_THRESHOLD)
        let mut seed: u64 = 0x5EED_CAFE_1234_5678;
        let mut next_f32 = || {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let bits = ((seed >> 40) as u32) as f32 / ((1u32 << 24) as f32);
            bits * 2.0 - 1.0
        };
        let vectors = (0..count)
            .map(|_| {
                let coords = (0..8).map(|_| next_f32()).collect::<Vec<_>>();
                CanonicalVector::new(coords).expect("finite vector")
            })
            .collect::<Vec<_>>();
        let refs = vectors.iter().collect::<Vec<_>>();
        let index = HnswIndex::build(&refs, DistanceMetric::Euclidean).expect("large shard build");

        let k = 10usize;
        let query_count = 20usize;
        let mut total_hits = 0usize;
        for _ in 0..query_count {
            let query =
                CanonicalVector::new((0..8).map(|_| next_f32()).collect()).expect("query vector");
            let mut exact = refs
                .iter()
                .enumerate()
                .map(|(idx, vec)| {
                    let dist = compute_distance(
                        query.components(),
                        vec.components(),
                        DistanceMetric::Euclidean,
                    );
                    (idx, dist)
                })
                .collect::<Vec<_>>();
            exact.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            let truth: std::collections::BTreeSet<usize> =
                exact.into_iter().take(k).map(|(idx, _)| idx).collect();

            let approx = index
                .search(&query, &refs, k as u32, 9_500)
                .expect("large shard search");
            let hits = approx.iter().filter(|c| truth.contains(&c.index)).count();
            total_hits += hits;
        }
        let recall = total_hits as f64 / (query_count * k) as f64;
        assert!(
            recall >= 0.90,
            "large-shard (> {LARGE_SHARD_THRESHOLD} rows) HNSW top-{k} recall {recall:.3} fell below 0.90"
        );
    }
}
