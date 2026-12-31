//! Closed raw durable-writer architecture inventory. No mutation authority.
// req: STO-012, PRJ-004, REC-001
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

const MAX_FILES: usize = 2048;
const MAX_FILE_BYTES: usize = 4 * 1024 * 1024;
const MAX_TOTAL_BYTES: usize = 32 * 1024 * 1024;

fn rust_files(root: &Path, files: &mut Vec<PathBuf>, depth: u16, entries: &mut usize) {
    assert!(depth <= 32);
    for entry in fs::read_dir(root).unwrap() {
        *entries += 1;
        assert!(*entries <= 4096);
        let entry = entry.unwrap();
        let kind = entry.file_type().unwrap();
        assert!(
            !kind.is_symlink(),
            "native source tree cannot hide caller aliases"
        );
        if kind.is_dir() {
            rust_files(&entry.path(), files, depth + 1, entries);
        } else if entry.path().extension().is_some_and(|value| value == "rs") {
            assert!(kind.is_file());
            files.push(entry.path());
            assert!(files.len() <= MAX_FILES);
        }
    }
}
fn quoted(source: &[u8], mut position: usize, quote: u8) -> usize {
    while position < source.len() {
        match source[position] {
            b'\\' => position += 2,
            value if value == quote => return position + 1,
            _ => position += 1,
        }
    }
    panic!("unterminated Rust quoted literal")
}
fn raw_end(source: &[u8], position: usize) -> Option<usize> {
    let mut cursor = position;
    if matches!(source.get(cursor), Some(b'b' | b'c')) {
        cursor += 1;
    }
    if source.get(cursor) != Some(&b'r') {
        return None;
    }
    cursor += 1;
    let start = cursor;
    while source.get(cursor) == Some(&b'#') {
        cursor += 1;
    }
    let hashes = cursor - start;
    if source.get(cursor) != Some(&b'"') {
        return None;
    }
    assert!(hashes <= 255);
    cursor += 1;
    while cursor < source.len() {
        if source[cursor] == b'"'
            && source
                .get(cursor + 1..cursor + 1 + hashes)
                .is_some_and(|tail| tail.iter().all(|value| *value == b'#'))
        {
            return Some(cursor + 1 + hashes);
        }
        cursor += 1;
    }
    panic!("unterminated Rust raw literal")
}
fn character_end(source: &str, position: usize) -> Option<usize> {
    let bytes = source.as_bytes();
    if bytes.get(position) != Some(&b'\'') {
        return None;
    }
    let mut end = position + 1;
    if bytes.get(end) == Some(&b'\\') {
        end += 1;
        match bytes.get(end)? {
            b'x' => end += 3,
            b'u' => {
                end += 1;
                if bytes.get(end) != Some(&b'{') {
                    return None;
                }
                end += 1;
                while bytes.get(end).is_some_and(|value| *value != b'}') {
                    end += 1;
                }
                if bytes.get(end) != Some(&b'}') {
                    return None;
                }
                end += 1;
            }
            _ => end += 1,
        }
    } else {
        let value = source.get(end..)?.chars().next()?;
        if matches!(value, '\'' | '\n') {
            return None;
        }
        end += value.len_utf8();
    }
    (bytes.get(end) == Some(&b'\'')).then_some(end + 1)
}
fn lexical_with_literals(source: &str, include_literals: bool) -> Vec<&str> {
    let bytes = source.as_bytes();
    let mut position = 0;
    let mut tokens = Vec::new();
    while position < bytes.len() {
        if bytes[position..].starts_with(b"//") {
            while position < bytes.len() && bytes[position] != b'\n' {
                position += 1;
            }
        } else if bytes[position..].starts_with(b"/*") {
            position += 2;
            let mut depth = 1_u32;
            while depth > 0 {
                assert!(position < bytes.len(), "unterminated Rust comment");
                if bytes[position..].starts_with(b"/*") {
                    depth = depth.checked_add(1).unwrap();
                    position += 2;
                } else if bytes[position..].starts_with(b"*/") {
                    depth -= 1;
                    position += 2;
                } else {
                    position += 1;
                }
            }
        } else if let Some(end) = raw_end(bytes, position) {
            if include_literals {
                tokens.push(&source[position..end]);
            }
            position = end;
        } else if bytes[position] == b'"' {
            let end = quoted(bytes, position + 1, b'"');
            if include_literals {
                tokens.push(&source[position..end]);
            }
            position = end;
        } else if let Some(end) = character_end(source, position) {
            if include_literals {
                tokens.push(&source[position..end]);
            }
            position = end;
        } else if bytes[position].is_ascii_whitespace() {
            position += 1;
        } else {
            let start = position;
            if bytes[position].is_ascii_alphabetic() || bytes[position] == b'_' {
                position += 1;
                while bytes
                    .get(position)
                    .is_some_and(|value| value.is_ascii_alphanumeric() || *value == b'_')
                {
                    position += 1;
                }
            } else {
                // Unicode punctuation/comments cannot split a UTF-8 slice.
                position += source[position..].chars().next().unwrap().len_utf8();
            }
            tokens.push(&source[start..position]);
        }
    }
    tokens
}
fn lexical(source: &str) -> Vec<&str> {
    lexical_with_literals(source, false)
}
fn body_digest(source: &str) -> String {
    let mut hash = Sha256::new();
    for token in lexical_with_literals(source, true) {
        // Rustfmt's optional trailing commas do not enlarge a physical writer
        // recipe. Literals, identities, every call and all other syntax remain.
        if token == "," {
            continue;
        }
        hash.update((token.len() as u64).to_be_bytes());
        hash.update(token.as_bytes());
    }
    hash.finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn callers(source: &str) -> BTreeMap<String, usize> {
    let tokens = lexical(source);
    let mut current = None;
    let mut pending = None;
    let mut stack = Vec::new();
    let mut rows = BTreeMap::new();
    for (index, token) in tokens.iter().enumerate() {
        match *token {
            "fn" if tokens.get(index + 1).is_some_and(|name| {
                name.as_bytes()
                    .first()
                    .is_some_and(|value| value.is_ascii_alphabetic() || *value == b'_')
            }) =>
            {
                pending = tokens.get(index + 1).copied()
            }
            "{" => {
                stack.push(current);
                if let Some(function) = pending.take() {
                    current = Some(function);
                }
            }
            "}" => current = stack.pop().expect("balanced Rust body"),
            ";" => pending = None,
            "commit_durable" if index == 0 || tokens[index - 1] != "fn" => {
                let function = current.expect("raw writer reference outside function inventory");
                *rows.entry(function.to_owned()).or_default() += 1;
            }
            _ => {}
        }
    }
    rows
}
fn function_bodies(source: &str) -> BTreeMap<String, Vec<String>> {
    let tokens = lexical(source);
    let mut pending = None;
    let mut stack = Vec::new();
    let mut bodies: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (index, token) in tokens.iter().enumerate() {
        match *token {
            "fn" if tokens.get(index + 1).is_some_and(|name| {
                name.as_bytes()
                    .first()
                    .is_some_and(|value| value.is_ascii_alphabetic() || *value == b'_')
            }) =>
            {
                let offset = token.as_ptr() as usize - source.as_ptr() as usize;
                pending = Some((tokens[index + 1], offset));
            }
            "{" => stack.push(pending.take()),
            "}" => {
                if let Some((name, start)) = stack.pop().expect("balanced Rust body") {
                    let end = token.as_ptr() as usize - source.as_ptr() as usize + 1;
                    let digest = body_digest(&source[start..end]);
                    bodies.entry(name.to_owned()).or_default().push(digest);
                }
            }
            ";" => pending = None,
            _ => {}
        }
    }
    for values in bodies.values_mut() {
        values.sort();
    }
    bodies
}

#[test]
fn source_raw_writer_lexer_detects_methods_ufcs_references_and_ignores_literals() {
    let text = r###"fn owner<'a>() { value.commit_durable(x); SharedRedb::commit_durable(y);
        let method=SharedRedb::commit_durable; let c='x'; let escaped='\'';
        let unicode='é'; let lifetime:&'a str="commit_durable(x)";
        /* outer /* commit_durable() */ nested */ // commit_durable()
        let raw=r##"commit_durable(x)"##;
        fn nested(){other.commit_durable(z);} value.commit_durable(q);
    }"###;
    assert_eq!(
        callers(text),
        BTreeMap::from([("nested".to_owned(), 1), ("owner".to_owned(), 4)])
    );
    let original = "fn owner(){let table=\"derived\"; shared.commit_durable(tx);}";
    let enlarged =
        "fn owner(){let table=\"projection_source_rows/v1\"; shared.commit_durable(tx);}";
    assert_eq!(callers(original), callers(enlarged));
    assert_ne!(
        function_bodies(original),
        function_bodies(enlarged),
        "an existing caller cannot silently expand its Source absence recipe"
    );
}

#[test]
fn raw_durable_writers_match_reviewed_source_absence_and_fresh_guard_inventory() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    let mut entries = 0;
    rust_files(&root, &mut files, 0, &mut entries);
    files.sort();
    let mut total = 0_usize;
    let mut actual = Vec::new();
    for path in files {
        let length = usize::try_from(fs::metadata(&path).unwrap().len()).unwrap();
        total = total.checked_add(length).unwrap();
        assert!(length <= MAX_FILE_BYTES && total <= MAX_TOTAL_BYTES);
        let bytes = fs::read(&path).unwrap();
        assert_eq!(bytes.len(), length);
        let source = std::str::from_utf8(&bytes).unwrap();
        let relative = path
            .strip_prefix(&root)
            .unwrap()
            .to_str()
            .unwrap()
            .replace('\\', "/");
        let bodies = function_bodies(source);
        for (function, count) in callers(source) {
            let digest = bodies
                .get(&function)
                .expect("physical raw writer body")
                .clone();
            actual.push((relative.clone(), function, count, digest));
        }
    }
    // PathBuf sorts path components, while this public-relative inventory uses
    // String tuple ordering. Compare the same canonical row order exactly.
    actual.sort();
    let expected = reviewed_inventory();
    assert_eq!(
        actual, expected,
        "raw durable caller family changed; review its exact Source absence/guard before admitting it"
    );
}

fn reviewed_inventory() -> Vec<(String, String, usize, Vec<String>)> {
    // Filled only from the reviewed actual source composition. Test callers are
    // included, so cfg parsing cannot hide a newly added production bypass.
    REVIEWED
        .iter()
        .map(|(path, function, count, digests)| {
            (
                (*path).to_owned(),
                (*function).to_owned(),
                *count,
                digests.iter().map(|value| (*value).to_owned()).collect(),
            )
        })
        .collect()
}
const REVIEWED: &[(&str, &str, usize, &[&str])] = &[
    (
        // Renewed for WP-978 (ADR-0399): the fixture starts from a Fresh V3
        // store instead of the removed legacy fixture; its raw write is the
        // same malformed metadata row.
        "administration.rs",
        "submitted_service_audit_refuses_partial_malformed_and_unknown_v3_metadata",
        1,
        &["0773c2c027c8ff29c8324a3e84d71c190c1d4ad3b1d6a5ec0bd9d14587ff7ca5"],
    ),
    (
        "changelog_bootstrap_attachment_tests.rs",
        "bootstrap_attachment_at_the_hold_population_ceiling_does_not_need_an_extra_slot",
        1,
        &["a1eca32728f6e2cf90134ef8eb7d2f0f7af0e7bfa3abe0f918282d39bac6d7cb"],
    ),
    (
        "changelog_bootstrap_attachment_tests.rs",
        // Renewed for WP-978: the substituted lineages keep the original
        // catalog V3; the raw writes are unchanged.
        "follower_acknowledgement_cannot_replace_a_foreign_or_miskeyed_prior_hold",
        1,
        &["cf90fc9335e16b0f69ffeb6589304e92645bb41d80b254ba916d59938564eb7d"],
    ),
    (
        "changelog_bootstrap_custody_tests.rs",
        "bootstrap_custody_cancellation_preserves_shared_candidate_capacity_and_pin_bound",
        1,
        &["9f43c0f74acdd3a79fee6b56149eff167fdb10cfbee8130aa46e02b921921f5f"],
    ),
    (
        "changelog_bootstrap_custody_tests.rs",
        "bootstrap_custody_refuses_retired_changed_corrupt_and_unclassified_evidence",
        1,
        &["5a863fdd333dc67bcf340fd8341dfcad7f1642203b703d9454b1a3004b5a3c27"],
    ),
    (
        "changelog_follower_acknowledgement.rs",
        "follower_acknowledgement_refuses_incomplete_stale_and_unclassified_preparation",
        1,
        &["2b28b11a957f63d9adb5385daee4df611fbb0d0db71e802d47b7725827cbd25e"],
    ),
    (
        "changelog_source_accounting_holds_tests.rs",
        "accounting_hold_validation_retired_policy_requires_its_genuine_release_evidence",
        1,
        &["d9f2bf9b13a0d592ab4ae9c671dbe44353f87b06cf5071fb0116d925410f4ec4"],
    ),
    (
        "changelog_source_accounting_holds_tests.rs",
        "source_accounting_refuses_changed_or_incomplete_floor_evidence",
        1,
        &["b669a102eb7603c33a29c69cba3b084368fbcfa37a2e8823f2b4a4d5fbf75d83"],
    ),
    (
        "changelog_source_checkpoint_license.rs",
        "checkpoint_license_still_refuses_a_missing_receipt_inside_claimed_checkpoint_coverage",
        1,
        &["dc9eca5e3ef961ad7a8b40e8d66222a4cf7897d7fb5b043c0ed143c956074960"],
    ),
    (
        "changelog_source_continuation_tests.rs",
        "a_changed_source_allocator_is_revalidated_by_every_continuation",
        2,
        &["d2ecd335689ba3799fffca3497e968fdc6c6b85a2b49651387d7b6b1503c209c"],
    ),
    (
        "changelog_source_continuation_tests.rs",
        "changed_receipt_preimages_and_gaps_refuse_continuation_and_release_failed_pins",
        1,
        &["c69fa68c0ab729d52363a0d0c60b279827ccb9da34cfa26809d0070ce98815b2"],
    ),
    (
        "changelog_source_continuation_tests.rs",
        // Reviewed for WP-1008 (ADR-0416 Amendment 1): the raw write commits a
        // saga row with no mutation inventory, so unknown() moves the epoch.
        "on_the_captured_immediate_path",
        1,
        &["4a58cd295930beeb5b27a7f351c3179ac70b55e149424abbcf9c25cbf5c278d6"],
    ),
    (
        "changelog_source_continuation_tests.rs",
        // Reviewed for WP-1008 (ADR-0416 Amendment 1): the raw write commits a
        // saga row with no mutation inventory, so unknown() moves the epoch.
        "on_the_journaled_maintenance_writer_and_its_checkpoint_materialization",
        1,
        &["c91b6483783253ce839c7c3fd753213c0098c2e609de0842c35737453dc09746"],
    ),
    (
        "changelog_source_continuation_tests.rs",
        // Reviewed for WP-1008 (ADR-0416 Amendment 1): the raw write commits a
        // saga row with no mutation inventory, so unknown() moves the epoch.
        "on_the_prepared_immediate_receipt",
        1,
        &["ebe5fa1ccec7b7e69a510c66d2aa9671fef406666ae9962fdedf8d164dcbb25d"],
    ),
    (
        "changelog_source_continuation_tests.rs",
        "unclassified_publication_invalidates_a_proof_even_when_source_roots_are_equal",
        1,
        &["599455fcea772698699be4b3d04d0e16ecd74ab7235948e2453bb62f825d124c"],
    ),
    (
        "changelog_source_control_refusal_tests.rs",
        "exhaust_allocator",
        1,
        &["ab3fa17345d9f89d3f91c04b0f8bd9b6fa5f2bf2dfd4abbb268ebfeb4c729107"],
    ),
    (
        "changelog_source_control_refusal_tests.rs",
        "exhausted_control_allocator_refuses_hold_and_prune_before_any_mutation",
        1,
        &["308d7d417f097f7d97ee501e3c700b2a578553d3059be5f1c102f0c832c7e8b9"],
    ),
    (
        // Renewed for the WP-1016 review: a write fence names its cause
        // (`fence_writes(None)`); its commit and Source absence are unchanged.
        "changelog_source_control_refusal_tests.rs",
        "retained_control_handles_refuse_after_clean_or_writer_fencing",
        1,
        &["5827e99ea0d7de20653fdc8a6f0d5256a94c1e4edede05cd9f07142338ea0f46"],
    ),
    (
        "changelog_source_control_refusal_tests.rs",
        "source_hold_population_bound_includes_all_kinds_and_refuses_before_allocation",
        2,
        &["362073777145a9ad4c4fb7fb02b19e3ec9efd2897b6f13c2bcae961344458635"],
    ),
    (
        "changelog_source_control_refusal_tests.rs",
        // Renewed for WP-978: the foreign and stale lineages keep the fence's
        // catalog V3; the raw writes are unchanged.
        "source_hold_refuses_substitution_foreign_epoch_regression_and_unknown_rows_without_writes",
        1,
        &["efe980bf3345d0bad93e1b53d31be23eaaaab527273d2984c6796e84aabcee2f"],
    ),
    (
        "changelog_source_prefix_refresh.rs",
        "prefix_refresh_publication_during_session_setup_discards_the_candidate",
        1,
        &["1c704a4753670482e5fab00006044aae9fb82262ca1433f299a929a7a554e0e2"],
    ),
    (
        // ADR-0418 decision 6: a raw status write under a journaled claim
        // changes the before-image the checkpoint then refuses as corruption.
        "derived/tests/journaled_transition_receipts.rs",
        "a_checkpoint_refuses_a_changed_before_image_as_corruption",
        1,
        &["bd1a11ed6053a5f55bac8d5175e33df69224820c90f8fd42a02436ae57a3a930"],
    ),
    (
        // WP-1000 (ADR-0407): one empty durable commit on an initialized
        // test store, proving a full evidence outlet never blocks a writer.
        // It opens no table and writes no Source row.
        "evidence_outlet_tests.rs",
        "a_saturated_outlet_drops_and_counts_without_blocking_a_commit",
        1,
        &["0a030fd833d51dc25b973d5710f689cbcfe55df2f016f292328132b9ee4d3725"],
    ),
    (
        // Renewed for WP-1015 (ADR-0420 decision 5): the cleanup quota is
        // named by the root tracker, not the deleted locator pool; the raw
        // write is unchanged.
        "extent_reclamation.rs",
        "extent_reader_tracking_is_bounded_and_releases_dropped_roots",
        1,
        &["c9095c37a5741b7d4f360452a33498b60c071491004894a54d90ee8e375ccf30"],
    ),
    (
        "fixtures.rs",
        "contract_migration_stage_ports_fixture",
        1,
        &["25ef3ea1933222c7324e55d86e29f4686c3d6d2d1ebf7be80f82d2588560929c"],
    ),
    (
        "fresh_store_fixture_tests.rs",
        "attach_follower_image",
        1,
        &["00de5d8dbca222d677ea9ffc63ec9d9d003b05ad80409e0fec75a67f064f4a97"],
    ),
    (
        "primary_fence_proof_tests.rs",
        "primary_fence_source_evidence_keeps_pruned_registration_evidence_but_requires_retained_candidate",
        1,
        &["73c99c4f894b5ef54e14febcddbcffb990593952bde3e29e7c5f23b9c4810f78"],
    ),
    (
        "primary_fence_selection_tests.rs",
        "primary_fence_selection_never_masks_corrupt_source_as_request_refusal",
        1,
        &["70140a247af4834449312fbd2a45bb685f204305a792ef012b0bcdc6ebc9e977"],
    ),
    (
        "query.rs",
        "missing_entities_table_on_point_query_is_backend_integrity",
        1,
        &["7dc27ab2550862deb298a25cd1ee4e53f5da52737403d2f18f4af9a0910b0f45"],
    ),
    (
        "replication_administration_write_tests.rs",
        "registration_capacity_refuses_new_identity_but_preserves_legacy_adoption",
        1,
        &["6e151261081cfb44d90bdc5742eec1583b9358feef318da846310c9f3246ff14"],
    ),
    (
        "replication_policy_ack_tests.rs",
        "attached_fixture",
        1,
        &["c74ddfb9f96dd6e3e2f3b6a8f9276dfff2a4ae0152acd141dccbb1e21914d736"],
    ),
    (
        "replication_policy_bootstrap_tests.rs",
        "retired_artifact_custody_requires_exact_release_evidence",
        1,
        &["30e2235adccc7e43780bb432e8d7a7c2304c5df81a6d68e9946ffba9bdf4de28"],
    ),
    (
        "replication_registration_links_tests.rs",
        "advisory_progress_refuses_a_retired_policy_stored_under_a_foreign_key",
        1,
        &["93c71ad083caccec97e9413f0fb912823f81eebbcfd922f1e2711e739c380fc2"],
    ),
    (
        "replication_registration_links_tests.rs",
        "complete_source_validation_uses_one_pin_and_refuses_erased_registration_evidence",
        1,
        &["36bbf0299b4cc7e9cad0929d219559be48ba404c5f7495ce7df0066607fd4782"],
    ),
    (
        "replication_registration_links_tests.rs",
        "retired_tombstone_retains_audit_links_without_pinning_old_physical_receipts",
        1,
        &["0a19f9f4c63037e9068d77fd8ac142137867bd7eddb840bb4fb3eca3d47a395c"],
    ),
    (
        "replication_registration_links_tests.rs",
        "store_record",
        1,
        &["9d34f34cb7e80a4166fab73ac88e8d104dbedd95da0e1524d3c284258af301e5"],
    ),
    (
        "retention/eligible_bytes_tests.rs",
        "logical_bytes_corrupt_locator_refuses_instead_of_crediting_partial_retained_work",
        1,
        &["334979754c1c6f47f0ff9b9f73ed23cc9142af9dc779aebfe2ce4ac8a8971e88"],
    ),
    (
        "retention/logical_observer_tests.rs",
        "logical_bytes_gap_refuses_and_owner_retirement_releases_metric_work",
        1,
        &["85bfcd0003beb6d76c67c718aa0093122d3ee6549932d17e943f4912f8704fae"],
    ),
    (
        "retention/logical_observer_tests.rs",
        "logical_bytes_preserve_original_operator_hold_and_refuse_unknown_prefix_as_zero",
        2,
        &["056777d5c7e3951eaf9b78626341b3639fcc170285036b338fd1e84944c0182c"],
    ),
    (
        "startup/background_history.rs",
        "completed_prefix_requires_the_exact_original_publication_even_with_equal_history",
        1,
        &["cb489dc2ba85501600b2fc48acd10f6050bd5c91a4bdf910c3a2894516826a17"],
    ),
    (
        "startup/background_history.rs",
        "prefix_refresh_discards_stale_structural_and_catalog_pages",
        1,
        &["420401714cfa924231e6cf7a00b0a450d99c21fe288351630668c4c9988df1b9"],
    ),
    (
        "startup/native_source_continuation_tests.rs",
        // Reviewed for WP-1008 (ADR-0416 Amendment 1): the raw write commits a
        // saga row with no mutation inventory, so unknown() moves the epoch.
        "an_independent_write_keeps_the_qualification_epoch_on_the_group_commit_journal",
        1,
        &["a384fc2e3db76a58b7b080c80ff027e61f93372b1bbfd69f26bf39b00ebdb843"],
    ),
    (
        "startup/offline_logical_proof_tests.rs",
        "complete_logical_proof_refuses_a_later_unclassified_native_commit",
        1,
        &["4d6c36dbef92d8dfd1ac1c309f884f1f0a8e8d9c03c054f7eae970afbddd4688"],
    ),
    (
        "startup/offline_logical_proof_tests.rs",
        "complete_logical_reader_handoff_refuses_a_changed_epoch_catalog_or_cancellation",
        1,
        &["e6a6553a1435172570ef1c2c833043e0d2374c4c2e4baf650a870f068d882a1e"],
    ),
    (
        "startup/offline_logical_proof_tests.rs",
        "complete_logical_reader_keeps_original_bytes_and_refuses_later_mutation_or_cancellation",
        1,
        &["5a81360cd1941c5834a75d35f28243f240581cc539d1949baf69a823bc272408"],
    ),
    (
        "startup/query_module_retention_tests.rs",
        "cold_query_module_read_still_refuses_substituted_activation_audit",
        1,
        // Renewed for ADR-0418: the fixture refreshes the durable read
        // frontier after its raw commit; no write recipe changed.
        &["f4a78f83bcaf42badef901e4b10c3f08996651cd56e6e4a18593162888c7caff"],
    ),
    (
        "startup/tests.rs",
        "same_count_value_drift_is_rejected_by_the_session_commit_epoch",
        2,
        &["c9bb35f5f5d42b3530d82b6a29971666450a23feaec24ff412b719590927f4b9"],
    ),
    (
        // Renewed for WP-978 (ADR-0399): the test's file lost the removed
        // catalog-V1 activation test; its own body and writer are unchanged.
        // Renewed for ADR-0442: test body updated for bounded dirty follower
        // startup assertions; its raw write is unchanged.
        "startup_v3_tests.rs",
        "follower_uses_existing_structural_and_catalog_validators_without_local_receipts",
        1,
        &["856b3ffa79e6cd710b0f9c3f04b10988cf3828e74de462165b9c362bce52b6f5"],
    ),
    (
        // Renewed for WP-978 (ADR-0399): the verified-CLEAN predecessor
        // argument is gone with the clean-close fast startup; the DIRTY
        // successor write and its Source absence argument are unchanged.
        // Renewed for WP-1015 (ADR-0420 decision 5): only the locator build
        // domain rearm calls left; the DIRTY write is unchanged.
        "store.rs",
        "advance_dirty_lifecycle_before_activation",
        1,
        &["356d11ad3b036bd4d801664c4262998d2175b203de8bafea463bf8aed1e1c9bf"],
    ),
    (
        "store.rs",
        "install_validated_prefix_entity_heads_table",
        1,
        &["3872bc10942dad0d3b6ccf2f38484adb52f05a647033b36e13a1b5e42fdfc504"],
    ),
    (
        // Admitted for WP-1015 (ADR-0420 Amendments 5 and 6): the fold of a
        // Hardened direct commit's deferred rows. Under the mutation lease and
        // the write fence it writes only the engine-derived COMMAND_LOCATORS
        // and OUTBOX_PENDING rows and the engine-derived `META` fold
        // watermark key, refusing a differing prior row as corruption, in
        // one durable commit; it opens no Source table.
        "store/deferred_fold.rs",
        "fold_deferred_rows_once_under_lease",
        1,
        &["9595c173f2ad345a4003ab5108a969aefcb8a467a4dd1d04e60f5903a0d35844"],
    ),
    (
        // Admitted for WP-1015 (ADR-0420 Amendments 5 and 7): a Standard
        // standalone fold through a target sequence (online retention or
        // overlay-ceiling admission when no async checkpoint is in flight).
        // Under the mutation lease and write fence it calls only
        // `stage.fold_through`, writing engine-derived COMMAND_LOCATORS and
        // OUTBOX_PENDING rows and the `META` fold watermark key in one durable
        // commit; it opens no Source table.
        "store/deferred_fold.rs",
        "fold_standard_deferred_through",
        1,
        &["18107bc8e7026f1d23833b1091fdf3e80ae33014215082dd8c21a7323a3930b3"],
    ),
    (
        // Renewed for WP-978 (ADR-0399): the legacy-fixture source creation
        // arm is deleted; Fresh V3 initialization is unchanged.
        // Renewed for the WP-1016 review: a write fence names its cause
        // (`fence_writes(None)`); its commit and Source absence are unchanged.
        "store/initialization.rs",
        "initialize_source",
        1,
        &["bb8edab6bc87f6bc1fce781f9829dc0a98e8027b7b8b583306e67e7d162a9574"],
    ),
    (
        "store/source_reclamation_drain_tests.rs",
        "off_gate_validation_corruption_releases_proof_and_reader_without_a_writer_turn",
        1,
        &["320543144ef391e8d120c2faf9b6825db0f9434ef8cb26c834cf8deb58f663b3"],
    ),
    (
        "store/tests.rs",
        "durable_root_capture_retries_the_engine_visible_before_identity_window",
        1,
        &["b6e74a1bd5d960ac6fbd4b22c5abbd8fffe94042980fdfa9e5c5cc783bb68a45"],
    ),
    (
        "store/transient_access.rs",
        // Renewed for WP-1015 (ADR-0420): the fixture plants a corrupt
        // successor row under the pinned locator read.
        // Renewed for WP-1015 (ADR-0420 decision 5): the fixture republishes
        // its test root instead of binding a locator generation.
        "assert_cached_payload_never_hides_successor_corruption",
        1,
        &["d1f67746c7c4641556277ef0dd76d851782154e037a41c88f85426a697fdff63"],
    ),
    (
        // Renewed for WP-978 (ADR-0399): only the removed verified-CLEAN
        // argument left its lifecycle calls.
        // Renewed for WP-1015 (ADR-0420 decision 5): only the locator build
        // domain assertions left; the raw write is unchanged.
        "store_changelog_lifecycle_tests.rs",
        "follower_restart_lifecycle_must_preserve_the_exact_upstream_successor",
        1,
        &["a9b2f3a171b0ad549fd8ef4890cff4d2ffa0931cc5b56ae110bfca15d7edd852"],
    ),
    (
        // Renewed for WP-1009 (ADR-0413 Amendment 2): the clean close stages
        // carried follower hold advances, source-only rows, in the same
        // transaction before its lifecycle record; its one durable commit
        // and its Source absence are unchanged.
        // Renewed for WP-991 (ADR-0392 decision 6): removed the obsolete
        // cache-copy projection checkpoint flush; its one durable commit and
        // its Source absence are unchanged.
        "store_graceful_close.rs",
        "write_final_clean_close_lifecycle_after_barrier",
        1,
        &["e94efc10fa296475b684d225509f878c2532c5d30682ddddcc6949ce5cf44d0e"],
    ),
    (
        // Renewed for ADR-0438: oversized prefix fallback emits a
        // registry-only completion receipt over the same single durable commit;
        // opens no Source table.
        "validated_prefix.rs",
        "write_checkpoint_with_completion",
        1,
        &["a4e6bafb452086655ca502e659a9ab6cca4e9b488d3877eae573acd82ce71b10"],
    ),
    (
        "vector_projection_control.rs",
        "columnar_control_fresh_rebuild_ignores_every_legacy_selector",
        1,
        &["ff0d4dd4c174e73430943baede7e42e928b99760e78be6e8bb6ec039247a74c6"],
    ),
];

// Any raw WriteTransaction/open_table/open_system_table helper that escapes the
// direct commit_durable caller body digest could otherwise acquire a second
// table recipe without touching commit_durable. A helper file change therefore
// requires renewing its reviewed Source-absence/Fresh-guard argument.
#[test]
fn raw_source_absence_recipe_files_match_reviewed_native_helpers() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut total = 0_usize;
    for (relative, expected) in REVIEWED_RECIPE_FILES {
        let path = root.join(relative);
        let metadata = fs::symlink_metadata(&path).unwrap();
        assert!(metadata.is_file() && !metadata.file_type().is_symlink());
        let length = usize::try_from(metadata.len()).unwrap();
        total = total.checked_add(length).unwrap();
        assert!(length <= MAX_FILE_BYTES && total <= MAX_TOTAL_BYTES);
        let bytes = fs::read(path).unwrap();
        assert_eq!(bytes.len(), length);
        let source = std::str::from_utf8(&bytes).unwrap();
        assert_eq!(
            &body_digest(source),
            expected,
            "reviewed native raw recipe helper changed: {relative}"
        );
    }
}

const REVIEWED_RECIPE_FILES: &[(&str, &str)] = &[
    (
        // Renewed for WP-978 (ADR-0399): the test-only V3 activation
        // primitive is deleted; only the frozen table definitions and the
        // pre-V3 registry constant remain, and no helper here writes.
        "changelog_v3_activation.rs",
        "05b2eda86750f2148460f2e0623b7998bcaab172deec9283ff455ddc1451845e",
    ),
    (
        // Renewed for WP-978 (ADR-0399): a capture under any catalog but V3
        // is refused as corrupt before a write; no table recipe changed.
        // Renewed for WP-953 (ADR-0380 decision 7): receipt sealing moved
        // into a free function over the same transaction, still opening only
        // META, and the new compose path seals then aborts that transaction,
        // so it commits nothing; no table recipe changed.
        // Renewed for WP-983 (ADR-0403 decision 11): the EpochStep
        // attribution joins the direct-attribution list; no table recipe
        // changed.
        // Renewed for WP-1015 (ADR-0420 decision 2): a receipt's COMMITS
        // put or delete also inserts or deletes that segment's derived
        // COMMAND_LOCATORS rows in the same transaction, checked against the
        // before-image; the engine-derived table is admitted beside the
        // catalog's namespaces. No source-table recipe changed.
        // Renewed for WP-1015 (ADR-0420 decision 5): the locator capability
        // and pending-metadata commit paths left; every receipt commits
        // through the source-usage footprint. No table recipe changed.
        // Renewed for WP-1015 (ADR-0420 Amendment 1): a receipt's COMMITS,
        // OUTBOX and OUTBOX_STATUS mutations also derive the engine-derived
        // OUTBOX_PENDING rows in the same transaction, and the inventory
        // admits both engine-derived tables. No source-table recipe changed.
        // Renewed for WP-1015 (ADR-0420 Amendment 1): a received status put
        // passes its before-image so a missing prior OUTBOX_PENDING row is
        // refused as corruption. No source-table recipe changed.
        // Renewed for WP-1015 (ADR-0420 Amendment 4): a direct commit of the
        // writer's own segment applies the rows it derived, after the same
        // before-image capture, now one shared helper; it opens only the
        // COMMITS and engine-derived tables the decoding path already did.
        // No source-table recipe changed.
        // Renewed for WP-1015 (ADR-0420 Amendments 5 and 6): a Hardened
        // direct commit stages its COMMAND_LOCATORS and OUTBOX_PENDING rows in
        // the deferred-rows map instead of writing them, and its first
        // deferring segment writes the engine-derived `META` fold watermark
        // key; status changes at or below the watermark still write
        // OUTBOX_PENDING directly. No source-table recipe changed.
        // Renewed for the Hardened writer's locator reads (WP-1015): the direct
        // transaction records whether it has written or handed out its locator
        // table, and answers a locator change over its begin root until then; no
        // table recipe changed.
        // Renewed for the WP-1015 review fixes and writer hot path: a Standard
        // direct transaction installs its drained fold separately from
        // `deferred` and advances the `META` fold watermark to the materialized
        // head, and deferring locator reads probe only `stage.staged_point`
        // before merging over the begin root; no source-table recipe changed.
        // Renewed for WP-991 (ADR-0392 decision 6): deleted the obsolete
        // cache-copy projection checkpoint flush helpers; no source-table
        // recipe changed.
        // Renewed for WP-994 (ADR-0392 decision 14 / ADR-0387 decision 6(a)):
        // threads `drained_journal: bool` into `vote_fence::require_permitted_for_origin`
        // so already-durable journaled maintenance frames drain cleanly while
        // direct writes remain strictly vote-fenced; no source-table recipe changed.
        // Renewed for ADR-0439 / WP-975: added `apply_bootstrap_page` helper
        // for streamed bootstrap materialization; no source-table recipe changed.
        "changelog_v3_write.rs",
        "022fb9362a3773b56979ddf24690adef045ef98221422ff3d43eb551dd3e94eb",
    ),
    (
        // Renewed for WP-998 (ADR-0399): `BYTE_TABLES` is now compiled only
        // for tests and benchmark support because the open-time byte-table
        // migration that read it is gone; no table recipe changed.
        // Renewed for WP-1015 (ADR-0420 decision 1): a fresh store creates
        // the engine-derived COMMAND_LOCATORS table; no source-table recipe
        // changed.
        // Renewed for WP-1015 (ADR-0420 Amendment 1): a fresh store also
        // creates the engine-derived OUTBOX_PENDING table, named with
        // COMMAND_LOCATORS in ENGINE_DERIVED_TABLES; no source-table recipe
        // changed.
        // Renewed for WP-1015 (ADR-0420 Amendment 5): names the
        // engine-derived `META` fold watermark key; no table recipe changed.
        // Renewed for WP-992 (ADR-0392 decision 9): names the sidecar-only
        // `META_SIDECAR_BINDING` key (not in primary `META_KEYS`); no source-table
        // recipe changed.
        "layout.rs",
        "32d34067036e83e3ae538a412ad16380c7ae71aa13a73b4af5dfb133b7263aff",
    ),
    (
        // Renewed for WP-998 (ADR-0399): the `cut` module declaration is
        // gone with the `V2ToV3` conversion it carried, so no helper in this
        // file installs source tables outside fresh initialization.
        // Renewed for WP-983 (771bdb33b): `require_fresh_v3_origin` now
        // classifies the origin oneof before decoding it, a read with no
        // write transaction or table open, so the argument is unchanged.
        // Renewed for WP-1014 (ADR-0419): imports `redb::ReadableTable as _`;
        // no table recipe changed.
        // Renewed for WP-991 (ADR-0392): gated two read-only source origin
        // helpers behind `#[cfg(any(test, feature = "projection-source-driver"))]`;
        // no table recipe changed.
        "native_source_fresh.rs",
        "3a8c7d741b0dc4ad3c99f231b630b81f09907f065befc989255b6b992848d869",
    ),
    (
        "source_usage_fresh.rs",
        "e1b18a34c5c0475ddbcfbc05127abca37b639929adfdc3570b7a8cc20ecc637a",
    ),
    (
        // Renewed for `RedbWriteAccess::require_catalog_v3_saga_rows`
        // (ADR-0381): it reads the store's cached saga row format and opens
        // no write table. Renewed again for the conversion host's registry
        // admission (WP-969), which adds no durable write. Renewed for WP-998
        // (ADR-0399): every open-time registry migration writer is deleted and
        // `ensure_current_storage_format` now only reads and refuses.
        // Renewed for WP-978 (ADR-0399): the clean-close fast startup's
        // certificate verifier is reduced to a read-only record
        // classification, and the DIRTY lifecycle writer lost its
        // verified-CLEAN argument; no table recipe changed.
        // Renewed again for WP-978: the legacy-fixture initializer and its
        // unused imports are gone; no table recipe changed. Renewed on the
        // rebase over main's store.rs changes and the WP-978 comment
        // corrections; no table recipe changed. Renewed for WP-1000
        // (ADR-0407): the legacy-journal refusal replaces a print and a path,
        // and `SharedRedb` gains the evidence outlet and its drain accessor;
        // no table recipe changed. Renewed again for WP-1000: the
        // legacy-journal refusal becomes `pub(crate)` so backup reuses it;
        // no table recipe changed. Renewed for WP-953 (ADR-0380 decision 7):
        // a direct write may seal its receipt and abort, restoring the
        // journal checkpoint; it opens no table and commits nothing.
        // Renewed for WP-983: store.rs re-exports
        // the retained epoch-step reader; no table recipe changed. Renewed
        // for WP-958 (ADR-0380 decision 5): the reversible cutover seal flag
        // refuses the existing write sites beside `write_fenced`; no table
        // recipe changed. The flag gained a `Proposed` state that admits the
        // proposal's withdrawal; no table recipe changed. Renewed for
        // ADR-0380 Amendment 1: the direct and deferred audit writes admit a
        // primary fence's own audits past the `Proposed` flag; no table
        // recipe changed. Renewed for WP-1009 (ADR-0413 Amendment 2): the
        // barrier drain and a direct write's drain stage carried follower
        // hold advances in their own transaction, through
        // `stage_carried_hold_advances`, which reads the history and writes
        // only source-only `ReplicationSourceHolds` rows; it opens no Source
        // table and the Fresh guard is unchanged. Renewed again for WP-1009
        // (Amendment 2 decision 4): those drains add the carried advance's
        // own footprint, so the owner may rebase across it; no table recipe
        // changed. Renewed again for WP-1009's review: a direct write
        // records its carried advances right after the engine commit, before
        // its post-commit steps; no table recipe changed. Renewed for
        // WP-1010 (ADR-0317 Amendment 1): the
        // journal sealer carries its preparation pacing and `SharedRedb`
        // publishes checkpoint progress; no table recipe changed. Renewed for
        // WP-1010 (ADR-0417): the on-demand deferral and its awaited
        // preparation are deleted, a source drain starts an in-place
        // checkpoint, and an admission waits off the lease for a full
        // extent's rotation; no table recipe changed. Renewed for WP-1010
        // (ADR-0417 Checks): the scheduled transition trigger is read through
        // a function a `test-fixtures` build may lower; no table recipe
        // changed. Renewed for ADR-0417 Amendment 1: fullness counts the
        // active extent's frames and reserves the sealed footer, and the
        // epoch admission waits for checkpoints in a bounded loop; no table
        // recipe changed. Renewed again: an in-lease drain's idle lane keeps
        // the extent's frame count; no table recipe changed. Renewed for
        // ADR-0417 Amendment 1 item 3: a rotation frees the checkpoint and
        // sealing names before it takes the runtime and refuses typed when a
        // seal is refused; no table recipe changed. Renewed for ADR-0418
        // decisions 1 and 4: the service-audit publication applies a
        // journaled outbox transition's transient delta and its fence wait
        // reaches the transition kill points; no table recipe changed.
        // Renewed for ADR-0418 decision 9: Standard refuses a direct outbox
        // or event-consumer transition, the admission drain and its census
        // stages are deleted, and follower mode refuses both transitions;
        // no table recipe changed. Renewed for WP-1012: offline archive
        // restore and contract migration open through
        // `open_with_commit_and_extent_profile`, a wrapper over the existing
        // extent-profile open; no table recipe changed. Renewed for ADR-0418
        // Amendment 1: frame headroom reports whether the frame took the
        // bounded backpressure, and offline maintenance opens in the extent
        // profile the store records; no table recipe changed. Renewed for
        // WP-1016 (ADR-0420 decision 8): a write fence records a storage
        // capacity cause and fenced writes refuse with it; no table recipe
        // changed. Renewed for the WP-1016 review: an overlay admission waits
        // off the lease until its request deadline and every fence names its
        // cause; no table recipe changed. Renewed for the WP-1016 rebase onto
        // WP-1012: a rotation's wait for the in-flight checkpoint ends with
        // the request deadline too; no table recipe changed. Renewed for the
        // WP-1016 final review: the sole command writer waits off the lease
        // for the headroom a write's own begin would wait for, before it runs
        // the write, a frame append's ENOSPC is an uncertain capacity failure
        // and an anchor failure fences with its cause; no table recipe
        // changed. Renewed for the not-a-store preflight refusal (AFC-003):
        // `format_preflight_storage_error` maps `NotAStore` to
        // `IncompatibleFormat` with the new-database remedy and its own
        // cause; no table recipe changed.
        // Renewed for WP-1015 (ADR-0420): COMMAND_LOCATORS rows are derived
        // beside their COMMITS row or stub, and each open gains its locator
        // cache scope; no source-table recipe changed.
        // Renewed for WP-1015 (ADR-0420 decision 5): locator generation,
        // capability, builder and sidecar code left; no table recipe changed.
        // Renewed for WP-1015 (ADR-0420 Amendment 1): the transient outbox
        // index, its deltas and lazy builder left; outbox reads are durable
        // OUTBOX_PENDING ranges. No table recipe changed.
        // Renewed for WP-1015 (ADR-0420 decision 5 part 2): the locator pool,
        // its charges and the transient index rebuild counters left. No
        // table recipe changed. Renewed for the WP-1015 rebase onto WP-1016:
        // the deferred maintenance write keeps WP-1016's request-deadline
        // wait without the removed native-dependency yield, and each fence
        // keeps its capacity cause where the transient indexes left; no
        // table recipe changed. Renewed for the WP-1015 gate fix: a staged
        // command segment keeps the locator rows the writer derived, for its
        // checkpoint to write without decoding the segment again; no table
        // recipe changed. Renewed for ADR-0420 Amendment 4: a direct commit
        // passes the writer's derived rows with its segment instead of
        // decoding it; no table recipe changed. Renewed for ADR-0420
        // Amendments 5 and 6: a Hardened direct write waits off the lease for
        // fold capacity and stages its derived rows in the deferred-rows map,
        // readers merge that map over the root, and the fold's own writer is
        // pinned separately (`store/deferred_fold.rs`); a graceful close
        // waits, after its lease, for the fold to hold the store for no pass.
        // No table recipe changed.
        // Renewed after rebasing WP-1015 onto main e8accb508: main's not-a-store
        // preflight refusal and WP-1015's deferred-rows close wait merge; no
        // table recipe changed.
        // Renewed for ADR-0420 Amendment 7: a Standard direct transaction folds
        // every row its checkpoints deferred, in its own transaction, before the
        // drained suffix or its own mutations, and installs the folded map with
        // its root; no table recipe changed.
        // Renewed for the Hardened writer's locator reads (WP-1015): a deferring
        // direct transaction that has written no COMMAND_LOCATORS row reads that
        // table through the root it began from, with its stage merged over it;
        // reads only, no table recipe changed.
        // Renewed for the Standard barrier drain's fold (WP-1015): a drain of
        // the published suffix folds the deferred map first and installs it
        // with its root, as a Standard direct transaction does; no table
        // recipe changed.
        // Renewed for the WP-1015 review fixes and reverse range read: a
        // Standard direct drain uses `install_drained_fold`, a barrier suffix
        // drain advances the `META` fold watermark to the materialized head,
        // checkpoint-start checks include Standard deferred-row bytes, and
        // `RedbWriteAccess::read_command_range_reverse` reads `COMMITS` in
        // reverse; no source-table recipe changed.
        // Renewed for WP-1014 (ADR-0419): mechanical redb 5.0 port
        // (`redb::BackendError` on `ExternalKillBarrierFileBackend`, infallible
        // `FileBackend::new`, and four `.range(` calls without key turbofish);
        // no table recipe changed.
        // Renewed for WP-1030 (ADR-0039 Amendment 2): `journal_frame_occupancy`
        // and `command_frame_ledger` only read the retained journal buffer's
        // length; no transaction or table recipe changed.
        // Renewed for WP-1016: the off-lease headroom check prepares a
        // checkpoint only when rotation names are free. The actual write
        // obtains the same lease and performs the same authoritative writes.
        // Renewed for WP-1026 (ADR-0427) and WP-1040 (ADR-0435). The
        // crate-private provider visitor re-export and V4 journal extent
        // wiring use existing read-only tables and captured overlays.
        // The Source-absence and Fresh-guard arguments continue to apply.
        // Renewed for WP-991 (ADR-0392 decision 6): replaced in-memory
        // `projection_checkpoints` map and checkpoint flush with `source_pins`
        // and `retention_rollover_demand`; no source-table write recipe added.
        // Renewed for WP-992 (ADR-0392 decision 9): added `derived_binding_written`
        // and sidecar-only `META_SIDECAR_BINDING` write inside `<db>.derived` on
        // first open/capture; no primary source-table write recipe changed.
        // Renewed for ADR-0442 / WP-1059: added `is_private_promotion_mode` and
        // `RedbCacheProfile` cache sizing plumbing; no source-table write recipe changed.
        // Renewed for ADR-0420 decision 8: `begin_attributed_write_admitting` yields
        // `mutation_gate` off-lease for all in-flight checkpoints and
        // `poll_async_checkpoint_locked` drops `journal_checkpoint` before blocking;
        // no source-table write recipe changed.
        "store.rs",
        "cdf9af9a01f4df58b49d90a41a7749c0949665c36f151cfd35df26b589a2e152",
    ),
    (
        // Admitted for WP-1015 (ADR-0420 Amendments 5 and 6): the fold's
        // table helpers. `apply_changes` writes only the engine-derived
        // COMMAND_LOCATORS and OUTBOX_PENDING rows, refusing a differing prior
        // row, and `write_watermark` only the engine-derived `META` fold
        // watermark key; neither opens a Source table.
        // Renewed for the close-wait test hooks (ADR-0420 Amendment 6):
        // cfg(test) hold and close-waiter state only; no table recipe changed.
        // Renewed for ADR-0420 Amendment 7: Standard fold limits, a checkpoint-
        // deferral flag, a fold writes its changes sorted by key, and a stage
        // can advance the watermark over rows its transaction wrote; no table
        // recipe changed.
        // Renewed for the WP-1015 review fixes and `RunBuilder` compaction:
        // read-only materialized-head inspection (answering segment stubs from
        // their inline summary), `test-fixtures` Standard fold-start/ceiling
        // overrides, `Vec<Entry>` staging and `Stage::staged_point`; no
        // source-table recipe changed.
        "deferred_rows.rs",
        "86660a1ea2fbd72e60e50dc7e92070f15b228ba58d8f09ad972ba61cc5bda28e",
    ),
    (
        // Renewed for WP-978 (ADR-0399): `SourceCreation::LegacyFixture`,
        // `initialize_legacy_fixture` and its metadata writer are deleted;
        // the Fresh V3 recipe is unchanged. Renewed for the WP-1016 review:
        // its write fences name their cause; the recipe is unchanged.
        "store/initialization.rs",
        "ed3c78829fc1c460a193f729f2f9e22397a25d2b5736c8da91b9c2749bae1651",
    ),
    (
        // Renewed for WP-998 (ADR-0399): the open-time legacy table
        // installation is deleted, so this file owns no write transaction.
        "store_export_ledger.rs",
        "cfecdafaf2b1ff2c0b92b02ab0b1bc6a54456d879fb848441090fa9c255dcf58",
    ),
    (
        // Renewed for WP-1009 (ADR-0413 Amendment 2): the final clean close
        // stages carried follower hold advances in its own transaction before
        // the lifecycle record; they write only source-only
        // `ReplicationSourceHolds` rows and open no Source table.
        // Renewed for WP-1015 (ADR-0420 decision 5): locator generation,
        // capability, builder and sidecar code left; no table recipe changed.
        // Renewed for ADR-0420 Amendment 5: the close barrier folds every
        // deferred row through the pinned fold writer before the lifecycle
        // record; no table recipe here changed.
        // Renewed for WP-991 (ADR-0392 decision 6): deleted the obsolete
        // cache-copy projection checkpoint flush; no table recipe changed.
        "store_graceful_close.rs",
        "d166b8ce57c87e23c8f77f03ab14700a00f468ac29e74166d6c012913286ffb2",
    ),
    (
        // Renewed for WP-1014 (ADR-0419): `std::convert::identity` drops the
        // `None`-arm borrow of `meta`, and two read ranges drop their key
        // turbofish; no table recipe changed.
        // Renewed for ADR-0438 / ADR-0442: added `plan_registry_only_completion_receipt`
        // and `write_registry_only_completion` for registry-only completion without
        // fabricating a validated-prefix checkpoint; no source-table recipe changed.
        "validated_prefix.rs",
        "5d312a5ae4bd37ba239c62e36bcb2c32384449296f75005f492f9c8cd7348fc7",
    ),
];
