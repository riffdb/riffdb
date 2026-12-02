//! Closed source-footprint qualification and read-only diagnosis.
use super::*;

fn command_segment() -> (Vec<u8>, riffdb_storage_api::StoredCommandSegmentV1) {
    let wire = include_str!("../../../fixtures/proto/durable-command-prefix-v7-wire-vectors.txt");
    let hex = wire
        .lines()
        .find_map(|line| line.strip_prefix("riffdb.storage.v1.StoredCommandSegmentV6\t"))
        .unwrap();
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|offset| u8::from_str_radix(&hex[offset..offset + 2], 16).unwrap())
        .collect::<Vec<_>>();
    let segment = crate::history_stub::decode_segment_value(&bytes)
        .unwrap()
        .into_parts()
        .0;
    (bytes, segment)
}

// req: STO-030, STO-032, END-008
#[test]
fn absent_canonical_service_backfill_preserves_every_existing_source_audit() {
    let (_, segment) = command_segment();
    let audit = segment.commands()[0].base().started_audit();
    let bytes = crate::codec::encode_administration_audit_record_v1(
        &riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(audit.clone()),
    )
    .unwrap();
    let mutation = CompositeMutationV1::put(
        T::Audit,
        crate::keys::encode_audit_key(audit.administration_sequence()).to_vec(),
        bytes.as_bytes().to_vec(),
    )
    .unwrap();
    let prior = Some(audit.administration_sequence());
    assert!(
        !SourceContinuationFootprint::composite(prior, std::slice::from_ref(&mutation))
            .is_append_only()
    );
    assert!(
        SourceContinuationFootprint::composite_checked(
            prior,
            std::slice::from_ref(&mutation),
            |_| Ok(None),
            |_| panic!("absent service audit needs no command lookup")
        )
        .unwrap()
        .is_append_only()
    );
    // A conflicting physical row cannot be mistaken for absence, even when
    // its logical service value happens to match the proposed insertion.
    assert!(
        !SourceContinuationFootprint::composite_checked(
            prior,
            std::slice::from_ref(&mutation),
            |_| Ok(Some(bytes.as_bytes().to_vec())),
            |_| panic!("reject mismatched preimage first")
        )
        .unwrap()
        .is_append_only()
    );
    let invalid = CompositeMutationV1::put(
        T::Audit,
        mutation.key().to_vec(),
        b"not-an-envelope".to_vec(),
    )
    .unwrap();
    assert!(
        !SourceContinuationFootprint::composite_checked(
            prior,
            &[invalid],
            |_| Ok(None),
            |_| panic!("reject malformed backfill first")
        )
        .unwrap()
        .is_append_only()
    );
}

// req: STO-030, STO-032, END-008
#[test]
fn locator_materialization_requires_exact_command_audit_and_reuses_one_native_segment() {
    use riffdb_storage_api::{StoredCommandAuditLocatorV1, StoredCommandAuditMemberV1 as Member};
    let (bytes, segment) = command_segment();
    let command = &segment.commands()[0];
    let mut originals = std::collections::BTreeMap::new();
    let mut mutations = Vec::new();
    for member in [Member::Started, Member::Terminal] {
        let audit = command.base().audit(member);
        let locator = riffdb_storage_api::encode_command_audit_locator_v1(
            StoredCommandAuditLocatorV1::new(command.commit_sequence(), member),
        )
        .unwrap();
        let after = crate::codec::encode_administration_audit_record_v1(
            &riffdb_storage_api::StoredAdministrationAuditRecordV1::Service(audit.clone()),
        )
        .unwrap();
        let key = crate::keys::encode_audit_key(audit.administration_sequence()).to_vec();
        originals.insert(key.clone(), locator.as_bytes().to_vec());
        mutations.push(
            CompositeMutationV1::replace(
                T::Audit,
                key,
                locator.as_bytes(),
                after.as_bytes().to_vec(),
            )
            .unwrap(),
        );
    }
    let prior = Some(command.base().terminal_audit().administration_sequence());
    let mut reads = 0;
    assert!(
        SourceContinuationFootprint::composite_checked(
            prior,
            &mutations,
            |mutation| Ok(originals.get(mutation.key()).cloned()),
            |_| {
                reads += 1;
                Ok(Some((
                    crate::keys::encode_application_sequence_key(segment.first_commit_sequence())
                        .to_vec(),
                    bytes.clone(),
                )))
            }
        )
        .unwrap()
        .is_append_only()
    );
    assert_eq!(
        reads, 1,
        "reuse one bounded decoded native segment for both members"
    );
    // An otherwise canonical wrong member is not a representation change.
    let wrong = riffdb_storage_api::encode_command_audit_locator_v1(
        StoredCommandAuditLocatorV1::new(command.commit_sequence(), Member::Terminal),
    )
    .unwrap();
    let substitution = CompositeMutationV1::replace(
        T::Audit,
        mutations[0].key().to_vec(),
        wrong.as_bytes(),
        mutations[0].value().unwrap().to_vec(),
    )
    .unwrap();
    assert!(
        !SourceContinuationFootprint::composite_checked(
            prior,
            &[substitution],
            |_| Ok(Some(wrong.as_bytes().to_vec())),
            |_| Ok(Some((
                crate::keys::encode_application_sequence_key(segment.first_commit_sequence())
                    .to_vec(),
                bytes.clone()
            )))
        )
        .unwrap()
        .is_append_only()
    );
    assert!(
        !SourceContinuationFootprint::composite_checked(
            prior,
            &mutations,
            |mutation| Ok(originals.get(mutation.key()).cloned()),
            |_| Ok(None)
        )
        .unwrap()
        .is_append_only()
    );
}

// req: STO-030, END-008
#[test]
fn source_continuation_read_only_forensic_census_child() {
    let Some(path) = std::env::var_os("RIFFDB_TEST_SOURCE_FOOTPRINT_CENSUS") else {
        return;
    };
    use redb::{ReadableDatabase, ReadableTable};
    let path = std::path::PathBuf::from(path);
    assert!(path.is_absolute() && path.as_os_str().len() <= 4096);
    assert!(
        std::fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_file()
    );
    let database = redb::ReadOnlyDatabase::open(&path).unwrap();
    let read = database.begin_read().unwrap();
    let _resolver = crate::history_stub::HistoryResolver::register_beside(&path, &read).unwrap();
    let rows = read
        .open_table(crate::changelog_v3_activation::HISTORY)
        .unwrap();
    let mut rejected = std::collections::BTreeMap::<String, u64>::new();
    let mut receipts = 0_u64;
    let mut invalid_receipts = 0_u64;
    for row in rows.iter().unwrap() {
        receipts += 1;
        assert!(
            receipts <= 10_000_000,
            "forensic receipt scan exceeds its bound"
        );
        let (_, value) = row.unwrap();
        let bytes = crate::history_stub::resolve_history_value(value.value()).unwrap();
        let receipt = riffdb_storage_api::AuthoritativeTransactionV3::decode(&bytes).unwrap();
        let mut invalid = false;
        for mutation in receipt.mutations() {
            if !unchanged_source_or_append(
                mutation.namespace(),
                mutation.key(),
                mutation.expected_hash(),
                mutation.value(),
                receipt.binding().predecessor_frontier.administration(),
            ) {
                invalid = true;
                let namespace = format!("{:?}", mutation.namespace());
                assert!(namespace.len() <= 128 && rejected.len() <= 256);
                *rejected.entry(namespace).or_default() += 1;
            }
        }
        invalid_receipts += u64::from(invalid);
    }
    println!(
        "riffdb-source-footprint-forensic-v1 receipts={receipts} rejected_receipts={invalid_receipts}"
    );
    for (namespace, count) in rejected {
        println!("riffdb-source-footprint-forensic-v1 namespace={namespace} count={count}");
    }
}

// req: STO-030, STO-031, STO-032, END-008
#[test]
fn continuation_footprint_refuses_old_audit_preimages_and_control_changes() {
    let prior = AdministrationSequence::new(7).unwrap();
    for invalid in [8_u64.to_be_bytes().to_vec(), vec![0; 9], vec![255; 9]] {
        assert!(!unchanged_source_or_append(
            N::Audit.into(),
            &invalid,
            None,
            Some(b"row"),
            Some(prior)
        ));
    }
    assert!(unchanged_source_or_append(
        N::Audit.into(),
        &crate::keys::encode_audit_key(AdministrationSequence::new(8).unwrap()),
        None,
        Some(b"row"),
        Some(prior)
    ));
    for sequence in [6_u64, 7] {
        assert!(!unchanged_source_or_append(
            N::Audit.into(),
            &crate::keys::encode_audit_key(AdministrationSequence::new(sequence).unwrap()),
            None,
            Some(b"row"),
            Some(prior)
        ));
    }
    assert!(!unchanged_source_or_append(
        N::Audit.into(),
        &crate::keys::encode_audit_key(AdministrationSequence::new(8).unwrap()),
        Some([1; 32]),
        Some(b"row"),
        Some(prior)
    ));
    assert!(!unchanged_source_or_append(
        N::AuditByRequest.into(),
        b"key",
        Some([1; 32]),
        None,
        Some(prior)
    ));
    for namespace in [
        N::RecordRegistry,
        N::HistoryIncarnation,
        N::ReplicationSourceHolds,
        N::ChangelogHistory,
        N::ChangelogHistoryState,
        N::LeadershipEpoch,
        N::AuthoritativeStateCatalog,
        N::CleanCloseLifecycle,
    ] {
        assert!(!unchanged_source_or_append(
            namespace.into(),
            b"key",
            None,
            Some(b"row"),
            Some(prior)
        ));
    }
    let mut unknown = SourceContinuationFootprint::fresh();
    unknown.combine(SourceContinuationFootprint::unknown());
    unknown.combine(SourceContinuationFootprint::fresh());
    assert!(!unknown.is_append_only());
}

const fn v1(namespace: N) -> N3 {
    N3::Existing(N2::Existing(namespace))
}

/// Hand-reviewed table, kept apart from `source_dependence` on purpose so a
/// change to either must be reconciled here (`ADR-0416` Amendment 1 decision
/// 1, Amendment 2). Each `RetainedHistory` namespace of the whole catalog
/// (V1, V2 and V3) with where source validation reads it, or why it fixes
/// the lineage, catalog, registry or format history is read under. Reviewed
/// against `changelog_v3_roots::validate_root_evidence`, the
/// `RetainedHistoryValidation` receipt and audit phases, and
/// `rebind_native_evidence`.
const RETAINED_HISTORY: [(N3, &str); 16] = [
    (
        v1(N::ChangelogHistory),
        "the receipts the walk validates; validate_terminal",
    ),
    (
        v1(N::ChangelogHistoryState),
        "decoded and checked by validate_root_evidence",
    ),
    (
        v1(N::NextChangelogTransaction),
        "checked by history.validate_allocator",
    ),
    (
        v1(N::ReplicationSourceHolds),
        "the registrations and fences the walk validates",
    ),
    (
        v1(N::Audit),
        "the walk's audit phase and primary admission validation",
    ),
    (v1(N::AuditByRequest), "the walk's audit phase"),
    (
        v1(N::LeadershipEpoch),
        "the lineage validate_root_evidence checks",
    ),
    (
        v1(N::AuthoritativeStateCatalog),
        "the catalog digest of the lineage",
    ),
    (v1(N::DatabaseIdentity), "the database of the lineage"),
    (v1(N::HistoryIncarnation), "the incarnation of the lineage"),
    (
        v1(N::RecordRegistry),
        "the registry admission of validate_root_evidence",
    ),
    (v1(N::FormatVersion), "the format history is read under"),
    (
        v1(N::CleanCloseLifecycle),
        "checked absent for an attached follower; source lifecycle",
    ),
    (
        v1(N::ChangelogV2RotationReceipt),
        "the V2-to-V3 rotation history is read under",
    ),
    (
        v1(N::ReplicationFollowerState),
        "decoded and checked against the lineage",
    ),
    (
        N3::Existing(N2::ReplicationPrimaryAdmission),
        "validate_admission and rebind_native_evidence",
    ),
];

/// Read by source validation yet `Independent` under Amendment 2: every
/// continuation re-reads and re-validates each from the successor root
/// (`continue_source` -> `root.history()` -> `read_checkpoint_roots` ->
/// `validate_roots`), so a stale value is never trusted.
const REVALIDATED_ON_CONTINUATION: [(N3, &str); 3] = [
    (
        v1(N::NextApplicationSequence),
        "decode_physical_frontier against the tail",
    ),
    (
        v1(N::NextAdministrationSequence),
        "decode_physical_frontier against the tail",
    ),
    (N3::ProjectionSourceAllocator, "validate_source_allocator"),
];

// req: REP-006, STO-030
/// Every catalog namespace has one classification. A write to an
/// `Independent` namespace (a saga row among them) keeps the qualification
/// epoch on every footprint; a write to a `RetainedHistory` namespace moves
/// it except as the appends continuation validates, and so does an
/// `unknown()` footprint.
#[test]
fn every_namespace_has_one_source_dependence_shared_by_every_footprint() {
    let prior = AdministrationSequence::new(7).unwrap();
    let retained = RETAINED_HISTORY.map(|(namespace, _)| namespace);
    let mut classified = 0;
    for namespace in riffdb_storage_api::AuthoritativeStateCatalogV3.namespaces() {
        classified += 1;
        let expected = if retained.contains(&namespace) {
            SourceDependence::RetainedHistory
        } else {
            SourceDependence::Independent
        };
        assert_eq!(source_dependence(namespace), expected, "{namespace:?}");
        // A replacement, never an append: only an Independent write keeps it.
        assert_eq!(
            unchanged_source_or_append(namespace, b"key", Some([1; 32]), Some(b"row"), Some(prior)),
            expected == SourceDependence::Independent,
            "{namespace:?}"
        );
    }
    assert_eq!(classified, 70, "the whole closed catalog is classified");
    for (namespace, read) in REVALIDATED_ON_CONTINUATION {
        assert_eq!(
            source_dependence(namespace),
            SourceDependence::Independent,
            "{namespace:?} ({read}) is re-validated by every continuation"
        );
    }
    for namespace in [
        N3::ProjectionSourceRows,
        N3::ProjectionSourceObjects,
        N3::ProjectionSourceRoots,
        N3::ProjectionSourceMaintenance,
        N3::GenerationSourceBases,
        N3::ProjectionSourceAllocator,
    ] {
        assert_eq!(
            source_dependence(namespace),
            SourceDependence::Independent,
            "{namespace:?}"
        );
    }
    // The composite journal tables share the classification: a saga row is
    // independent there as on the checkpointed path.
    for table in [
        T::ApplicationInstallationCampaigns,
        T::Entities,
        T::OutboxStatus,
    ] {
        let mutation = CompositeMutationV1::put(table, b"key".to_vec(), b"row".to_vec()).unwrap();
        assert!(SourceContinuationFootprint::composite(Some(prior), &[mutation]).is_append_only());
    }
    let replaced =
        CompositeMutationV1::replace(T::Audit, b"key".to_vec(), b"old", b"row".to_vec()).unwrap();
    assert!(!SourceContinuationFootprint::composite(Some(prior), &[replaced]).is_append_only());
    assert!(!SourceContinuationFootprint::unknown().is_append_only());
}

// req: REP-006, STO-030
/// The composite journal path classifies every mixed metadata key by the
/// same exhaustive classification `captured` uses, the V2 primary admission
/// and the V3 projection-source allocator included, and an undeclared key
/// fails closed.
#[test]
fn the_composite_path_classifies_every_metadata_key_as_captured_does() {
    let prior = AdministrationSequence::new(7).unwrap();
    let history = crate::changelog_v3_control_tests::fixture().2[0];
    let mut classified = Vec::new();
    for namespace in riffdb_storage_api::AuthoritativeStateCatalogV3.namespaces() {
        if namespace.table() != "meta" {
            continue;
        }
        let key = namespace.metadata_key().expect("a metadata singleton");
        let composite = SourceContinuationFootprint::composite(
            Some(prior),
            &[CompositeMutationV1::replace(
                T::Meta,
                key.as_bytes().to_vec(),
                b"old",
                b"row".to_vec(),
            )
            .unwrap()],
        )
        .is_append_only();
        // The receipt owner's checked allocator rides the journal on its own
        // exception; every other key follows the shared classification.
        let expected = namespace == N::NextChangelogTransaction
            || source_dependence(namespace) == SourceDependence::Independent;
        assert_eq!(composite, expected, "{namespace:?}");
        if let Ok(mutation) =
            AuthoritativeMutationV3::replace(namespace, key.as_bytes(), b"old", b"row")
            && namespace != N::NextChangelogTransaction
        {
            assert_eq!(
                SourceContinuationFootprint::captured(history, &[mutation]).is_append_only(),
                composite,
                "{namespace:?}: captured and composite disagree"
            );
        }
        classified.push(namespace);
    }
    for namespace in [
        N3::ProjectionSourceAllocator,
        N3::Existing(N2::ReplicationPrimaryAdmission),
    ] {
        assert!(classified.contains(&namespace), "{namespace:?}");
    }
    assert!(
        !SourceContinuationFootprint::composite(
            Some(prior),
            &[
                CompositeMutationV1::put(T::Meta, b"undeclared/v1".to_vec(), b"row".to_vec())
                    .unwrap()
            ]
        )
        .is_append_only(),
        "an undeclared metadata key fails closed"
    );
}
