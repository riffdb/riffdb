#![forbid(unsafe_code)]

//! Pins the operator-facing code of every closed storage failure kind.
// req: AFC-009

use std::collections::BTreeSet;

use riffdb_storage_api::StorageErrorKind;

const KINDS: [StorageErrorKind; 10] = [
    StorageErrorKind::Unavailable,
    StorageErrorKind::CommitStatusUnknown,
    StorageErrorKind::CorruptData,
    StorageErrorKind::IncompatibleFormat,
    StorageErrorKind::LimitExceeded,
    StorageErrorKind::InvariantViolation,
    StorageErrorKind::SequenceExhausted,
    StorageErrorKind::HistoryPruned,
    StorageErrorKind::RequestConflict,
    StorageErrorKind::SourceUnavailable,
];

/// The published code of each kind. The exhaustive match makes a new kind
/// fail to compile here until its code is pinned.
const fn pinned(kind: StorageErrorKind) -> &'static str {
    match kind {
        StorageErrorKind::Unavailable => "unavailable",
        StorageErrorKind::CommitStatusUnknown => "commit_status_unknown",
        StorageErrorKind::CorruptData => "corrupt_data",
        StorageErrorKind::IncompatibleFormat => "incompatible_format",
        StorageErrorKind::LimitExceeded => "limit_exceeded",
        StorageErrorKind::InvariantViolation => "invariant_violation",
        StorageErrorKind::SequenceExhausted => "sequence_exhausted",
        StorageErrorKind::HistoryPruned => "history_pruned",
        StorageErrorKind::RequestConflict => "request_conflict",
        StorageErrorKind::SourceUnavailable => "source_unavailable",
    }
}

#[test]
fn every_storage_error_kind_code_is_pinned_and_distinct() {
    let mut codes = BTreeSet::new();
    for kind in KINDS {
        assert_eq!(kind.as_str(), pinned(kind), "{kind:?}");
        assert!(
            kind.as_str()
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte == b'_'),
            "{kind:?} code is not snake_case"
        );
        assert!(codes.insert(kind.as_str()), "{kind:?} code is not distinct");
    }
}
