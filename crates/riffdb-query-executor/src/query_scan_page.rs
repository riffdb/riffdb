//! Result and continuation for one bounded index access.

use std::sync::Arc;

use crate::{MAX_QUERY_CONTINUATION_BYTES, QueryRow, QueryStepRows};

/// Owned result of one bounded index access inside the current read view.
#[derive(Clone, Debug)]
pub struct QueryScanPage {
    pub(super) rows: Vec<QueryRow>,
    pub(crate) shared_rows: Option<Arc<[QueryRow]>>,
    pub(super) epoch: u64,
    pub(super) scanned_rows: u64,
    pub(super) point_reads: u64,
    pub(super) continuation: Option<Vec<u8>>,
    pub(crate) predicates_verified: bool,
    pub(crate) bounded_progress: bool,
}

impl PartialEq for QueryScanPage {
    fn eq(&self, other: &Self) -> bool {
        self.rows_slice() == other.rows_slice()
            && self.epoch == other.epoch
            && self.scanned_rows == other.scanned_rows
            && self.point_reads == other.point_reads
            && self.continuation == other.continuation
            && self.bounded_progress == other.bounded_progress
    }
}

impl Eq for QueryScanPage {}

impl QueryScanPage {
    #[inline]
    pub(crate) fn rows_slice(&self) -> &[QueryRow] {
        match &self.shared_rows {
            Some(shared) => shared,
            None => &self.rows,
        }
    }

    #[inline]
    pub(crate) fn rows_len(&self) -> usize {
        self.rows_slice().len()
    }

    #[inline]
    pub(crate) fn into_step_rows(self) -> QueryStepRows {
        match self.shared_rows {
            Some(shared) => QueryStepRows::Shared(shared),
            None => QueryStepRows::Owned(self.rows),
        }
    }

    #[inline]
    pub(crate) fn into_rows_vec(self) -> Vec<QueryRow> {
        match self.shared_rows {
            Some(shared) => shared.as_ref().to_vec(),
            None => self.rows,
        }
    }

    #[inline]
    pub(crate) fn shared_verified(
        shared_rows: Arc<[QueryRow]>,
        epoch: u64,
        scanned_rows: u64,
        point_reads: u64,
        continuation: Option<Vec<u8>>,
    ) -> Option<Self> {
        (continuation
            .as_ref()
            .is_none_or(|value| !value.is_empty() && value.len() <= MAX_QUERY_CONTINUATION_BYTES)
            && (continuation.is_none() || scanned_rows > 0))
            .then_some(Self {
                rows: Vec::new(),
                shared_rows: Some(shared_rows),
                epoch,
                scanned_rows,
                point_reads,
                continuation,
                predicates_verified: true,
                bounded_progress: false,
            })
    }

    /// Constructs an exact-end page.
    #[must_use]
    pub fn exact_end(rows: Vec<QueryRow>, epoch: u64) -> Self {
        let work = rows.len() as u64;
        Self {
            scanned_rows: work,
            point_reads: work,
            rows,
            shared_rows: None,
            epoch,
            continuation: None,
            predicates_verified: false,
            bounded_progress: false,
        }
    }

    /// Constructs an exact-end policy-filtered page while retaining physical
    /// candidate work. Denied rows never enter `rows`, but they remain charged
    /// to the compiler-bounded scan ceiling.
    #[doc(hidden)]
    #[must_use]
    pub fn policy_exact_end(rows: Vec<QueryRow>, epoch: u64, scanned_rows: u64) -> Option<Self> {
        let point_reads = rows.len() as u64;
        (scanned_rows >= point_reads).then_some(Self {
            rows,
            shared_rows: None,
            epoch,
            scanned_rows,
            point_reads,
            continuation: None,
            predicates_verified: false,
            bounded_progress: false,
        })
    }

    /// Constructs a non-final page with explicit physical progress.
    ///
    /// Construction does not enforce `MAX_QUERY_SCANNED_ROWS`; the closed
    /// executor classifies an over-scan as [`crate::QueryExecutionError::BoundExceeded`]
    /// so adapters never map a knowable page bound into an integrity fault.
    pub fn continued(
        rows: Vec<QueryRow>,
        epoch: u64,
        scanned_rows: u64,
        continuation: Vec<u8>,
    ) -> Option<Self> {
        let point_reads = rows.len() as u64;
        (!continuation.is_empty()
            && continuation.len() <= MAX_QUERY_CONTINUATION_BYTES
            && scanned_rows > 0)
            .then_some(Self {
                rows,
                shared_rows: None,
                epoch,
                scanned_rows,
                point_reads,
                continuation: Some(continuation),
                predicates_verified: false,
                bounded_progress: false,
            })
    }

    pub(crate) fn bounded_progress(
        rows: Vec<QueryRow>,
        epoch: u64,
        scanned_rows: u64,
        continuation: Vec<u8>,
    ) -> Option<Self> {
        let mut page = Self::policy_exact_end(rows, epoch, scanned_rows)?;
        if continuation.is_empty() || continuation.len() > MAX_QUERY_CONTINUATION_BYTES {
            return None;
        }
        page.continuation = Some(continuation);
        page.bounded_progress = true;
        Some(page)
    }

    /// Constructs one backend-reported page for conformance and fault tests.
    ///
    /// The executor independently reconciles these counts with the returned
    /// rows and the plan fuel; this constructor intentionally performs only
    /// structural bounds checks (not the scan ceiling).
    #[doc(hidden)]
    pub fn reported(
        rows: Vec<QueryRow>,
        epoch: u64,
        scanned_rows: u64,
        point_reads: u64,
        continuation: Option<Vec<u8>>,
    ) -> Option<Self> {
        (continuation
            .as_ref()
            .is_none_or(|value| !value.is_empty() && value.len() <= MAX_QUERY_CONTINUATION_BYTES)
            && (continuation.is_none() || scanned_rows > 0))
            .then_some(Self {
                rows,
                shared_rows: None,
                epoch,
                scanned_rows,
                point_reads,
                continuation,
                predicates_verified: false,
                bounded_progress: false,
            })
    }
}
