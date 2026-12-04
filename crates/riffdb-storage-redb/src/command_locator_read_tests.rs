use super::*;

fn locator(first: u64) -> CommandDerivedLocator {
    CommandDerivedLocator {
        segment_first: CommitSequence::new(first).unwrap(),
        command_ordinal: 0,
        member_ordinal: 0,
        member: CommandDerivedMemberV1::Command,
    }
}

// req: STO-031
#[test]
fn the_positive_cache_stays_within_its_compiled_bound_and_evicts_least_recent() {
    let cache = LocatorCache::new(LOCATOR_CACHE_SHARDS * 4096);
    let scope = next_cache_scope();
    for index in 0..10_000_u64 {
        let mut key = vec![1_u8];
        key.extend_from_slice(&index.to_be_bytes());
        cache.insert(scope, key, locator(index + 1));
        assert!(cache.charged_bytes() <= LOCATOR_CACHE_SHARDS * 4096);
    }
    let mut newest = vec![1_u8];
    newest.extend_from_slice(&9_999_u64.to_be_bytes());
    assert_eq!(cache.get(scope, &newest), Some(locator(10_000)));
    let mut oldest = vec![1_u8];
    oldest.extend_from_slice(&0_u64.to_be_bytes());
    assert_eq!(
        cache.get(scope, &oldest),
        None,
        "the oldest entry was evicted"
    );
}

// req: STO-031
#[test]
fn a_cache_entry_answers_only_its_own_scope_and_key() {
    let cache = LocatorCache::new(LOCATOR_CACHE_BYTES);
    let (first, second) = (next_cache_scope(), next_cache_scope());
    cache.insert(first, vec![1, 7], locator(3));
    assert_eq!(cache.get(first, &[1, 7]), Some(locator(3)));
    assert_eq!(cache.get(second, &[1, 7]), None, "another open store");
    assert_eq!(cache.get(first, &[2, 7]), None, "another kind");
    cache.discard(first, &[1, 7]);
    assert_eq!(cache.get(first, &[1, 7]), None);
}
