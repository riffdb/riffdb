//! Streaming exact command-segment manifest and uniqueness validation for retained segments.
use super::*;
use riffdb_storage_api::DurableCodecErrorKind;
use riffdb_types::ContentHasher;

/// 16 MiB cap for in-memory uniqueness digest verification (524,288 × 32 B).
const MAX_UNIQUE_DIGESTS_IN_MEMORY: usize = 524_288;

const TAG_IDEMPOTENCY: u8 = 0x01;
const TAG_PROVENANCE: u8 = 0x02;
const TAG_AUDIT: u8 = 0x03;

fn tagged_digest(tag: u8, key: &[u8]) -> Result<[u8; 32], StorageError> {
    let payload_len = u64::try_from(key.len().saturating_add(1)).map_err(|_| invariant())?;
    let mut hasher = ContentHasher::new(riffdb_types::HashDomain::CanonicalValue, payload_len);
    hasher.update(&[tag]).map_err(|_| invariant())?;
    hasher.update(key).map_err(|_| invariant())?;
    let digest = hasher.finish().map_err(|_| invariant())?;
    Ok(*digest.as_bytes())
}

fn for_each_segment_digest(
    segment: &riffdb_storage_api::StoredCommandSegmentV1,
    mut sink: impl FnMut([u8; 32]),
) -> Result<(), StorageError> {
    for command in segment.commands() {
        let base = command.base();
        let identity = base
            .outcome()
            .identity()
            .storage_key()
            .map_err(|_| corrupt())?;
        sink(tagged_digest(
            TAG_IDEMPOTENCY,
            keys::encode_idempotency_key(&identity),
        )?);
        sink(tagged_digest(
            TAG_PROVENANCE,
            &keys::encode_provenance_key(base.provenance().provenance_id()),
        )?);
        for audit in [base.started_audit(), base.terminal_audit()] {
            sink(tagged_digest(
                TAG_AUDIT,
                &keys::encode_audit_by_request_key(
                    audit.request_id(),
                    audit.administration_sequence(),
                ),
            )?);
        }
    }
    Ok(())
}

fn check_sorted_unique(digests: &mut [[u8; 32]]) -> Result<(), StorageError> {
    digests.sort_unstable();
    if digests.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(corrupt());
    }
    Ok(())
}

pub(super) fn validate(
    transaction: &ReadTransaction,
    cancellation: &AtomicBool,
) -> Result<(), StorageError> {
    validate_with_digest_cap(transaction, cancellation, MAX_UNIQUE_DIGESTS_IN_MEMORY)
}

fn validate_with_digest_cap(
    transaction: &ReadTransaction,
    cancellation: &AtomicBool,
    max_digests: usize,
) -> Result<(), StorageError> {
    let cap = max_digests.max(1);
    let metadata = read_retained_metadata(transaction)?;
    let commits = transaction.open_table(COMMITS).map_err(table_error)?;
    let mut digests: Vec<[u8; 32]> = Vec::new();
    let mut overflowed = false;
    let mut total_digests: usize = 0;
    let mut predecessor = None;
    for row in commits.iter().map_err(precommit_storage_error)? {
        if cancellation.load(Ordering::Acquire) {
            return Err(storage_error(StorageErrorKind::Unavailable));
        }
        let (key, value) = row.map_err(precommit_storage_error)?;
        let decoded = match crate::history_stub::decode_retained_segment(value.value()) {
            Ok(decoded) => decoded,
            Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => continue,
            Err(error) => return Err(crate::error::codec_error(error)),
        };
        let segment = decoded.value();
        if segment.database_id() != metadata.database_id()
            || segment.history_incarnation() > metadata.history_incarnation()
            || key.value() != keys::encode_application_sequence_key(segment.first_commit_sequence())
            || predecessor
                .is_some_and(|digest| segment.predecessor_segment_digest() != Some(digest))
            || crate::application::build_command_segment_manifest(
                segment.commands(),
                segment.first_commit_sequence(),
            )? != *segment.manifest()
        {
            return Err(corrupt());
        }
        predecessor = Some(segment.segment_digest());
        total_digests = total_digests.saturating_add(segment.commands().len().saturating_mul(4));
        if !overflowed {
            for_each_segment_digest(segment, |digest| {
                if !overflowed {
                    if digests.len() >= cap {
                        overflowed = true;
                        digests.clear();
                        digests.shrink_to_fit();
                    } else {
                        digests.push(digest);
                    }
                }
            })?;
        }
    }
    if !overflowed {
        return check_sorted_unique(&mut digests);
    }

    // Adaptive byte-range partitioning when total history exceeds `cap` digests (P-20):
    // chooses the smallest power-of-two partition count (2..=256) giving >= 2x headroom
    // per bucket and bisects only buckets that overflow, preserving the strict `cap * 32`
    // byte memory ceiling without running 256 full COMMITS scans right above the threshold.
    let buckets = (total_digests.saturating_mul(2) / cap)
        .max(2)
        .next_power_of_two()
        .min(256);
    let width = 256 / buckets;
    let mut ranges: Vec<(Vec<u8>, u8, u8)> = Vec::with_capacity(buckets);
    for idx in (0..buckets).rev() {
        let lo = u8::try_from(idx * width).map_err(|_| invariant())?;
        let hi = u8::try_from((idx + 1) * width - 1).map_err(|_| invariant())?;
        ranges.push((Vec::new(), lo, hi));
    }
    while let Some((prefix, lo, hi)) = ranges.pop() {
        digests.clear();
        let mut bucket_overflowed = false;
        let depth = prefix.len();
        for row in commits.iter().map_err(precommit_storage_error)? {
            if cancellation.load(Ordering::Acquire) {
                return Err(storage_error(StorageErrorKind::Unavailable));
            }
            let (_, value) = row.map_err(precommit_storage_error)?;
            let decoded = match crate::history_stub::decode_retained_segment(value.value()) {
                Ok(decoded) => decoded,
                Err(error) if error.kind() == DurableCodecErrorKind::UnexpectedRecordType => {
                    continue;
                }
                Err(error) => return Err(crate::error::codec_error(error)),
            };
            for_each_segment_digest(decoded.value(), |digest| {
                if !bucket_overflowed
                    && digest.starts_with(&prefix)
                    && (lo..=hi).contains(&digest[depth])
                {
                    if digests.len() >= cap {
                        bucket_overflowed = true;
                    } else {
                        digests.push(digest);
                    }
                }
            })?;
            if bucket_overflowed {
                break;
            }
        }
        if bucket_overflowed {
            if lo < hi {
                let mid = lo + (hi - lo) / 2;
                ranges.push((prefix.clone(), mid + 1, hi));
                ranges.push((prefix, lo, mid));
            } else {
                if depth + 1 >= 32 {
                    // Identical 32-byte digests exceed cap -> guaranteed duplicate.
                    return Err(corrupt());
                }
                let mut child = Vec::with_capacity(depth + 1);
                child.extend_from_slice(&prefix);
                child.push(lo);
                ranges.push((child.clone(), 128, 255));
                ranges.push((child, 0, 127));
            }
        } else {
            check_sorted_unique(&mut digests)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use riffdb_storage_api::DatabaseInitializationPort;

    // req: REP-007, AFC-007
    #[test]
    fn private_graph_locator_presence_preserves_legacy_compatibility_and_requires_new_rows() {
        let scope = crate::test_path::ScopedDirectory::new("private-graph-locators");
        let mut store = crate::RedbStore::open(scope.join("fixture.redb")).unwrap();
        let database_id =
            DatabaseId::from_unix_milliseconds_and_random(1_700_000_000_000, [0x41; 10]).unwrap();
        store.initialize_database(database_id).unwrap();
        let read = store.shared.database.begin_read().unwrap();
        validate(&read, &AtomicBool::new(false)).unwrap();
    }

    #[test]
    fn bounded_digest_uniqueness_checker_detects_duplicates_and_accepts_distinct() {
        let mut unique = vec![
            tagged_digest(TAG_IDEMPOTENCY, b"k1").unwrap(),
            tagged_digest(TAG_PROVENANCE, b"k1").unwrap(),
            tagged_digest(TAG_AUDIT, b"k1").unwrap(),
            tagged_digest(TAG_IDEMPOTENCY, b"k2").unwrap(),
        ];
        check_sorted_unique(&mut unique).expect("distinct tagged keys must pass");
        unique.push(tagged_digest(TAG_IDEMPOTENCY, b"k1").unwrap());
        assert!(check_sorted_unique(&mut unique).is_err());
    }
}
