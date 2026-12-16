//! Real bootstrap and follower receipt checks, including an intra-group predecessor.
// req: REP-007, REP-003, REC-001
use super::*;
use riffdb_storage_api::*;
use riffdb_storage_redb::{
    RedbBootstrapMaterializer, RedbBootstrapStage, RedbFollowerApplier, RedbFollowerStore,
};

#[path = "v3_follower_checkpoint.rs"]
mod follower_checkpoint;
#[cfg(unix)]
#[path = "follower_cutover_crash.rs"]
mod follower_cutover_crash;
#[path = "v3_reserved_catalog_frame.rs"]
mod reserved_catalog_frame;
#[path = "v3_store_instance_identity.rs"]
mod store_instance_identity;

pub(super) fn inputs() -> StartupValidationInputs {
    let key = ReadableDigestKey::v1(DigestKeyId::new(1).unwrap());
    StartupValidationInputs::new(
        Timestamp::new(1_700_000_000, 0).unwrap(),
        ReadableCapabilityDigestInventory::new(vec![key]).unwrap(),
        ReadableIdempotencyDigestInventory::new(vec![key]).unwrap(),
    )
}

pub(super) fn open_follower(path: &Path) -> RedbFollowerApplier {
    open_follower_with_profile(path, RedbCommitProfile::Standard)
}

pub(super) fn open_follower_with_profile(
    path: &Path,
    profile: RedbCommitProfile,
) -> RedbFollowerApplier {
    let mut session = RedbFollowerStore::open_with_commit_profile(path, profile)
        .unwrap()
        .begin_structural_evidence(inputs())
        .unwrap();
    let mut cursor =
        StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
    let end = loop {
        match session
            .read_structural_evidence(cursor, EvidencePageLimit::new(64).unwrap())
            .unwrap()
        {
            StructuralEvidencePage::Page { findings, next, .. } => {
                assert!(findings.is_empty(), "{findings:?}");
                cursor = next;
            }
            StructuralEvidencePage::ExactEnd(end) => break end,
        }
    };
    let (_catalog, historical) = validate_catalog_history(&mut session).unwrap().into_parts();
    let opened = session.finish(end, historical).unwrap();
    opened
        .into_parts()
        .3
        .into_follower_after_catalog_validation()
        .unwrap()
}

/// The store instance every follower [`bootstrap`] materializes records.
pub(super) fn bootstrapped_store_instance() -> riffdb_types::StoreInstanceId {
    riffdb_types::StoreInstanceId::from_unix_milliseconds_and_random(1, [0x5a; 10]).unwrap()
}

pub(super) fn bootstrap(ports: &RedbOperationalPorts, path: &Path) -> ChangelogHistoryStateV3 {
    let source_path = path.with_extension("source-transfer");
    let mut build = ports
        .begin_replication_bootstrap_v3(
            &source_path,
            ReplicationSourceHoldIdV1::new([0x73; 16]).unwrap(),
        )
        .unwrap();
    while !build.advance().unwrap() {}
    let held = build.finish().unwrap();
    let manifest = held.manifest();
    let mut stage =
        RedbBootstrapStage::create(&path.with_extension("receiver-transfer"), manifest).unwrap();
    for ordinal in 1..=manifest.page_count() {
        stage
            .append(&held.read_page(ordinal).unwrap().encode().unwrap())
            .unwrap();
    }
    let mut materializer = RedbBootstrapMaterializer::create(
        &path.with_extension("candidate"),
        stage.into_materialization_input().unwrap(),
    )
    .unwrap();
    while materializer.copy_next_page().unwrap().is_some() {}
    materializer
        .finish(bootstrapped_store_instance())
        .unwrap()
        .validate(inputs())
        .unwrap()
        .publish(path)
        .unwrap()
        .release_for_startup()
        .unwrap();
    manifest.fence().history()
}

// Drop required independent index work and reseal both layers. This preserves
// net agreement even when the omitted delete revives an earlier in-group put.
fn missing_index_mutations(
    receipt: &AuthoritativeTransactionV3,
    case: u8,
) -> AuthoritativeTransactionV3 {
    let graph = receipt
        .mutations()
        .iter()
        .find(|m| m.namespace() == N::Commits)
        .unwrap();
    let decoded = decode_command_segment_v1(graph.value().unwrap()).unwrap();
    let segment = decoded.value();
    let mut commands = segment.commands().to_vec();
    let last = commands.last_mut().unwrap();
    let prefix = last.prefix_evidence().unwrap();
    let mutations = prefix
        .mutations()
        .iter()
        .filter(|m| {
            m.namespace() != N::SecondaryIndexes
                || match case {
                    10 => false,
                    11 => m.value().is_some(),
                    12 => m.value().is_none(),
                    _ => panic!("omission case"),
                }
        })
        .cloned()
        .collect();
    *last = StoredCommandCapsuleV2::from_base_with_entity_transitions(
        last.base().clone(),
        last.index_generation_transitions().to_vec(),
        last.entity_transitions().to_vec(),
    )
    .unwrap()
    .with_prefix_evidence(
        CommandPrefixEvidenceV1::new(prefix.predecessor(), prefix.covered(), mutations).unwrap(),
    )
    .unwrap();
    let mut accumulator = AuthoritativeMutationAccumulatorV3::default();
    for command in &commands {
        for mutation in command.prefix_evidence().unwrap().mutations() {
            accumulator.record(mutation.clone()).unwrap();
        }
    }
    let mut net = accumulator.finish().unwrap();
    let draft = StoredCommandSegmentV1::new(
        segment.database_id(),
        segment.history_incarnation(),
        segment.predecessor_segment_digest(),
        commands,
        segment.manifest().clone(),
        CommandSegmentDigestV1::from_bytes([0; 32]),
    )
    .unwrap();
    let (segment, encoded) = seal_and_encode_command_segment_v1(draft).unwrap();
    for mutation in receipt.mutations() {
        if mutation.namespace() == N::Commits {
            net.push(
                AuthoritativeMutationV3::put(
                    N::Commits,
                    mutation.key(),
                    mutation.expected_hash(),
                    encoded.as_bytes(),
                )
                .unwrap(),
            );
        } else if !CommandPrefixEvidenceV1::supports_namespace(
            mutation
                .namespace()
                .as_v1()
                .expect("frozen predecessor prefix namespace"),
        ) {
            net.push(mutation.clone());
        }
    }
    net.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    let original =
        AuthoritativeTransactionV3::new(receipt.binding(), receipt.attribution(), net).unwrap();
    let prefixes = segment
        .commands()
        .iter()
        .map(|c| c.prefix_evidence().unwrap())
        .collect::<Vec<_>>();
    validate_command_prefix_mutations_v1(&prefixes, &original).unwrap();
    original
}

// A valid original receipt and segment checksum cannot make a nested value a
// vector record. Keep the physical final graph unchanged in the startup case;
// only the retained prefix contains this extra row.
fn unexpected_vector_mutation(
    receipt: &AuthoritativeTransactionV3,
    case: u8,
) -> AuthoritativeTransactionV3 {
    let graph = receipt
        .mutations()
        .iter()
        .find(|m| m.namespace() == N::Commits)
        .unwrap();
    let decoded = decode_command_segment_v1(graph.value().unwrap()).unwrap();
    let segment = decoded.value();
    let mut commands = segment.commands().to_vec();
    let last = commands.last_mut().unwrap();
    let prefix = last.prefix_evidence().unwrap();
    let entity_row = prefix
        .mutations()
        .iter()
        .find(|m| m.namespace() == N::Entities)
        .unwrap();
    let entity = decode_entity_record_v1(entity_row.value().unwrap()).unwrap();
    let field = entity.value().fields().fields()[0].0;
    let lineage = entity.value().schema_binding().lineage().as_bytes();
    let partition = last.base().outcome().partition_key().as_bytes();
    let mut observation_key = Vec::new();
    observation_key.extend_from_slice(&u16::try_from(lineage.len()).unwrap().to_be_bytes());
    observation_key.extend_from_slice(lineage);
    observation_key.extend_from_slice(&u32::try_from(partition.len()).unwrap().to_be_bytes());
    observation_key.extend_from_slice(partition);
    observation_key
        .extend_from_slice(&entity.value().target().entity_type_id().get().to_be_bytes());
    observation_key.extend_from_slice(&field.get().to_be_bytes());
    let (namespace, key) = match case {
        13 | 17 => {
            let mut key = entity_row.key().to_vec();
            key.extend_from_slice(&field.get().to_be_bytes());
            (N::VectorEvidence, key)
        }
        14 => {
            let mut key = u32::try_from(observation_key.len())
                .unwrap()
                .to_be_bytes()
                .to_vec();
            key.extend_from_slice(&observation_key);
            key.extend_from_slice(entity_row.key());
            (N::VectorEvidenceIndex, key)
        }
        15 => (N::VectorObservations, observation_key),
        16 => {
            let mut key = vec![0, 0, b'V', b'H', 1];
            key.extend_from_slice(&u16::try_from(lineage.len()).unwrap().to_be_bytes());
            key.extend_from_slice(lineage);
            (N::VectorObservations, key)
        }
        _ => panic!("vector case"),
    };
    let typed;
    let bytes = if case == 17 {
        let value = entity.value();
        let evidence = StoredVectorEvidenceV1::new(
            value.target().clone(),
            last.base().outcome().partition_key().clone(),
            field,
            value.entity_version(),
            last.commit_sequence(),
            Some(last.commit_sequence()),
            None,
            value.schema_binding().clone(),
            last.base().commit().provenance_id(),
            last.base().commit().plan().clone(),
        )
        .unwrap();
        typed = encode_vector_evidence_v1(&evidence).unwrap();
        typed.as_bytes()
    } else {
        entity_row.value().unwrap()
    };
    let extra = AuthoritativeMutationV3::put(namespace, &key, None, bytes).unwrap();
    let mut mutations = prefix.mutations().to_vec();
    mutations.push(extra.clone());
    mutations.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    *last = StoredCommandCapsuleV2::from_base_with_entity_transitions(
        last.base().clone(),
        last.index_generation_transitions().to_vec(),
        last.entity_transitions().to_vec(),
    )
    .unwrap()
    .with_prefix_evidence(
        CommandPrefixEvidenceV1::new(prefix.predecessor(), prefix.covered(), mutations).unwrap(),
    )
    .unwrap();
    if case == 17 {
        assert!(
            riffdb_catalog::validate_command_prefix_index_images_v1(
                validated_contract_bundle(),
                last
            )
            .is_err(),
            "catalog must refuse evidence for a field without a production vector spec"
        );
    }
    let draft = StoredCommandSegmentV1::new(
        segment.database_id(),
        segment.history_incarnation(),
        segment.predecessor_segment_digest(),
        commands,
        segment.manifest().clone(),
        CommandSegmentDigestV1::from_bytes([0; 32]),
    )
    .unwrap();
    let (segment, encoded) = seal_and_encode_command_segment_v1(draft).unwrap();
    let mut net = receipt.mutations().to_vec();
    let graph = net
        .iter_mut()
        .find(|m| m.namespace() == N::Commits)
        .unwrap();
    *graph = AuthoritativeMutationV3::put(
        N::Commits,
        graph.key(),
        graph.expected_hash(),
        encoded.as_bytes(),
    )
    .unwrap();
    net.push(extra);
    net.sort_by(|a, b| (a.namespace(), a.key()).cmp(&(b.namespace(), b.key())));
    let original =
        AuthoritativeTransactionV3::new(receipt.binding(), receipt.attribution(), net).unwrap();
    let prefixes = segment
        .commands()
        .iter()
        .map(|c| c.prefix_evidence().unwrap())
        .collect::<Vec<_>>();
    validate_command_prefix_mutations_v1(&prefixes, &original).unwrap();
    original
}

// Semantic-prior substitutions retain exact receipt/prefix net agreement; a
// real predecessor join is needed to refuse them. Separate cases substitute a
// wrong nested envelope or break a retained raw precondition.
fn contradictory_prefix(
    receipt: &AuthoritativeTransactionV3,
    case: u8,
) -> AuthoritativeTransactionV3 {
    if case >= 13 {
        return unexpected_vector_mutation(receipt, case);
    }
    if case >= 10 {
        return missing_index_mutations(receipt, case);
    }
    let graph = receipt
        .mutations()
        .iter()
        .find(|m| m.namespace() == N::Commits)
        .unwrap();
    let decoded = decode_command_segment_v1(graph.value().unwrap()).unwrap();
    let segment = decoded.value();
    let last = segment.commands().last().unwrap();
    let mut transitions = last.entity_transitions().to_vec();
    let mut epochs = last.index_generation_transitions().to_vec();
    let prefix = last.prefix_evidence().unwrap();
    let mut mutations = prefix.mutations().to_vec();
    let (namespace, post_image) = if case >= 6 {
        let row = prefix
            .mutations()
            .iter()
            .find(|m| m.namespace() == N::SecondaryIndexes && m.value().is_some())
            .unwrap();
        if case == 6 {
            (
                N::SecondaryIndexes,
                prefix
                    .mutations()
                    .iter()
                    .find(|m| m.namespace() == N::EntityChainHeads)
                    .unwrap()
                    .value()
                    .unwrap()
                    .to_vec(),
            )
        } else {
            let decoded = decode_index_entry_v2(row.value().unwrap()).unwrap();
            let entry = decoded.value();
            let mut partition =
                riffdb_types::PartitionKeyBuilder::new(entry.partition_key().aggregate_type_id());
            partition.push_u64(999).unwrap();
            let key = if case == 9 {
                let schema =
                    &validated_contract_bundle().bundle().schema().entities()[0].indexes()[0];
                let decoded = schema.key_schema().decode_index(entry.key()).unwrap();
                schema
                    .key_schema()
                    .encode_index(
                        &[riffdb_types::CanonicalValue::U64(999)],
                        decoded.entity_key().clone(),
                    )
                    .unwrap()
            } else {
                entry.key().clone()
            };
            let entry = StoredIndexEntryV2::new(
                key,
                entry.schema_binding().clone(),
                if case == 8 {
                    riffdb_types::CanonicalRecord::new(vec![(
                        riffdb_types::FieldId::new(999).unwrap(),
                        riffdb_types::CanonicalValue::U64(7),
                    )])
                    .unwrap()
                } else {
                    entry.covered_values().clone()
                },
                if case >= 8 {
                    entry.partition_key().clone()
                } else {
                    partition.finish().unwrap()
                },
            )
            .unwrap();
            (
                N::SecondaryIndexes,
                encode_index_entry_v2(&entry).unwrap().into_bytes(),
            )
        }
    } else if case == 4 {
        let head = prefix
            .mutations()
            .iter()
            .find(|m| m.namespace() == N::EntityChainHeads)
            .unwrap();
        (N::Entities, head.value().unwrap().to_vec())
    } else if case == 5 {
        (
            N::IndexEpochs,
            encode_index_epoch_v1(epochs[0].post_image())
                .unwrap()
                .into_bytes(),
        )
    } else if case == 3 {
        let old = &epochs[0];
        let advance = IndexEpochAdvanceV1::new(
            old.target().clone(),
            old.post_image().schema_binding().clone(),
            IndexEpochPosition::Value(old.next()),
        )
        .unwrap();
        let bytes = encode_index_epoch_v1(advance.post_image())
            .unwrap()
            .into_bytes();
        epochs[0] = advance;
        (N::IndexEpochs, bytes)
    } else {
        let old = &transitions[0];
        let prior = if case == 1 {
            let EntityChainStateV1::Live { version, .. } = old.prior_state() else {
                panic!("live prior");
            };
            EntityChainStateV1::Live {
                version,
                value_hash: riffdb_types::EntityRecordHash::from_bytes([0x77; 32]),
            }
        } else {
            old.prior_state()
        };
        let replacement = CommittedEntityTransitionV1::new(
            old.command_sequence(),
            old.mutation_ordinal(),
            old.target().clone(),
            prior,
            old.prior_chain_revision() + u64::from(case == 2),
            old.prior_transition_hash(),
            old.next_state(),
        )
        .unwrap();
        let head = EntityChainHeadV1::from_stored_parts(
            replacement.target().clone(),
            replacement.prior_chain_revision() + 1,
            replacement.next_state(),
            replacement.command_sequence(),
            replacement.transition_hash(),
        )
        .unwrap();
        transitions[0] = replacement;
        (
            N::EntityChainHeads,
            encode_entity_chain_head_v1(&head).unwrap().into_bytes(),
        )
    };
    let row = mutations
        .iter_mut()
        .find(|m| m.namespace() == namespace && (case < 6 || m.value().is_some()))
        .unwrap();
    let changed_key = row.key().to_vec();
    let expected = if case == 5 {
        Some([0x66; 32])
    } else {
        row.expected_hash()
    };
    let replacement_key = if case == 9 {
        decode_index_entry_v2(&post_image)
            .unwrap()
            .value()
            .key()
            .as_bytes()
            .to_vec()
    } else {
        changed_key.clone()
    };
    *row =
        AuthoritativeMutationV3::put(namespace, &replacement_key, expected, &post_image).unwrap();
    let replacement = StoredCommandCapsuleV2::from_base_with_entity_transitions(
        last.base().clone(),
        epochs,
        transitions,
    )
    .unwrap()
    .with_prefix_evidence(
        CommandPrefixEvidenceV1::new(prefix.predecessor(), prefix.covered(), mutations).unwrap(),
    )
    .unwrap();
    if case == 7 {
        // This pure check must derive ownership from the key/schema, even
        // independently of the backend's command-epoch membership check.
        assert!(
            riffdb_catalog::validate_command_prefix_index_images_v1(
                validated_contract_bundle(),
                &replacement,
            )
            .is_err()
        );
    }
    let mut commands = segment.commands().to_vec();
    *commands.last_mut().unwrap() = replacement;
    let draft = StoredCommandSegmentV1::new(
        segment.database_id(),
        segment.history_incarnation(),
        segment.predecessor_segment_digest(),
        commands,
        segment.manifest().clone(),
        CommandSegmentDigestV1::from_bytes([0; 32]),
    )
    .unwrap();
    let (segment, encoded) = seal_and_encode_command_segment_v1(draft).unwrap();
    let mut net = receipt.mutations().to_vec();
    for row in &mut net {
        let value = if row.namespace() == namespace && row.key() == changed_key {
            Some(post_image.as_slice())
        } else if row.namespace() == N::Commits {
            Some(encoded.as_bytes())
        } else {
            None
        };
        if let Some(value) = value {
            *row = AuthoritativeMutationV3::put(
                row.namespace(),
                if case == 9 && row.namespace() == namespace {
                    &replacement_key
                } else {
                    row.key()
                },
                row.expected_hash(),
                value,
            )
            .unwrap();
        }
    }
    let original =
        AuthoritativeTransactionV3::new(receipt.binding(), receipt.attribution(), net).unwrap();
    let prefixes = segment
        .commands()
        .iter()
        .map(|c| c.prefix_evidence().unwrap())
        .collect::<Vec<_>>();
    let net = validate_command_prefix_mutations_v1(&prefixes, &original);
    if case == 5 {
        assert!(net.is_err());
    } else {
        net.unwrap();
    }
    original
}

fn copy_database_with_sidecars(source: &std::path::Path, target: &std::path::Path) {
    let source_name = source
        .file_name()
        .and_then(|name| name.to_str())
        .expect("utf-8 source database file name");
    let target_name = target
        .file_name()
        .and_then(|name| name.to_str())
        .expect("utf-8 target database file name");
    let source_dir = source.parent().expect("source database parent directory");
    let target_dir = target.parent().expect("target database parent directory");
    let mut copied_main = false;
    for entry in std::fs::read_dir(source_dir).unwrap() {
        let entry = entry.unwrap();
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if let Some(suffix) = name.strip_prefix(source_name)
            && (suffix.is_empty() || suffix.starts_with('.'))
            && entry.file_type().unwrap().is_file()
        {
            if suffix.is_empty() {
                copied_main = true;
            }
            let dst = target_dir.join(format!("{target_name}{suffix}"));
            std::fs::copy(entry.path(), dst).unwrap();
        }
    }
    assert!(copied_main, "main database file must be copied");
}

#[test]
fn follower_joins_prefix_facts_to_physical_and_intra_group_predecessors() {
    for count in [1, 2, 4] {
        let source = TestDatabasePath::new("prefix-prior-source");
        install_fixture(&source.0);
        let (ports, _receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
        let first = command_fixture_at(1);
        commit_command_fixture(&ports, &first);
        let base_follower_path = source.0.with_extension("follower.redb");
        let baseline = bootstrap(&ports, &base_follower_path);
        let second = superseding_command_fixture_at(2, 1, &first);
        let third = deleting_command_fixture_at(3, &second);
        let fourth =
            build_command_fixture(4, 1, Some(&third), AdmissionShape::VacantTerminal, false);
        let fifth = superseding_command_fixture_at(5, 1, &fourth);
        let commands = [second, third, fourth, fifth];
        commit_command_group(&ports, &commands[..count]);
        let pin = ports.published_changelog_snapshot_v3().unwrap();
        let mut cursor = pin
            .changelog_receipts_v3(baseline.lineage(), baseline.tail())
            .unwrap();
        let mut base_receipts = Vec::new();
        while let Some(receipt) = cursor.next_receipt().unwrap() {
            assert!(base_receipts.len() < 16);
            base_receipts.push(receipt);
        }
        drop(cursor);
        drop(pin);
        drop(_receiver);
        drop(ports);

        for case in [0, 1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16] {
            // The other terminal steps delete the row or leave its bytes
            // unchanged, so there is no index put to substitute in those cases.
            if count != 1 && case >= 6 {
                continue;
            }
            let case_db = TestDatabasePath::new("prefix-prior-follower-case");
            let path = case_db.0.clone();
            copy_database_with_sidecars(&base_follower_path, &path);
            let mut applier = open_follower(&path);
            let mut receipts = base_receipts.clone();
            let original = receipts.last_mut().unwrap();
            if case != 0 {
                *original = contradictory_prefix(original, case);
            }
            let expected = ChangelogHistoryPointV3::from_receipt(original).unwrap();
            let frame = ChangelogFrameV3::new(
                ChangelogFrameBindingV3::new(
                    baseline.lineage().database_id(),
                    baseline.lineage().history_incarnation(),
                    baseline.lineage().leadership_epoch().get(),
                    baseline.lineage().catalog_digest(),
                    baseline.tail().history_hash(),
                )
                .unwrap(),
                receipts,
            )
            .unwrap()
            .encode()
            .unwrap();
            if case == 0 {
                assert_eq!(applier.apply_frame(&frame).unwrap(), expected);
                assert_eq!(applier.apply_frame(&frame).unwrap(), expected);
                drop(applier);
                assert_eq!(
                    open_follower(&path).journal_tail_history().unwrap().tail(),
                    expected
                );
            } else {
                assert!(
                    applier.apply_frame(&frame).is_err(),
                    "count {count}, case {case}"
                );
                assert!(
                    applier.journal_tail_history().is_err(),
                    "refusal fences the handle"
                );
                drop(applier);
                assert_eq!(
                    open_follower(&path).journal_tail_history().unwrap(),
                    baseline
                );
            }
        }
    }
}

#[test]
fn startup_refuses_resealed_epoch_priors_and_secondary_index_images() {
    let base_source = TestDatabasePath::new("prefix-prior-startup-base");
    let anchor = install_fixture(&base_source.0);
    let (ports, _receiver) = observed_ports(&base_source.0, RedbCommitProfile::Hardened);
    let first = command_fixture_at(1);
    let second = superseding_command_fixture_at(2, 1, &first);
    commit_command_group(&ports, &[first, second]);
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = pin
        .changelog_receipts_v3(anchor.lineage(), anchor.tail())
        .unwrap();
    let receipt = loop {
        let receipt = cursor.next_receipt().unwrap().unwrap();
        if receipt
            .mutations()
            .iter()
            .any(|m| m.namespace() == N::Commits)
        {
            break receipt;
        }
    };
    drop(cursor);
    drop(pin);
    drop(_receiver);
    drop(ports);

    // Positive control: an unforged copy (with all db.redb* sidecars) must be
    // accepted so forged-case refusals cannot pass vacuously.
    {
        let control = TestDatabasePath::new("prefix-prior-startup-control");
        copy_database_with_sidecars(&base_source.0, &control.0);
        assert!(
            super::super::bounded_dirty_startup::corruption_refusal(&control.0).is_none(),
            "unforged copied database must open and scrub cleanly"
        );
    }

    for case in [13, 14, 15, 16, 3, 5, 6, 7, 8, 9, 10, 11, 12] {
        let source = TestDatabasePath::new("prefix-prior-startup");
        copy_database_with_sidecars(&base_source.0, &source.0);
        let forged = contradictory_prefix(&receipt, case);
        let database = Database::open(&source.0).unwrap();
        let write = database.begin_write().unwrap();
        for row in forged.mutations().iter().filter(|m| {
            matches!(
                m.namespace()
                    .as_v1()
                    .expect("frozen predecessor forged prefix namespace"),
                N::Commits | N::IndexEpochs
            )
        }) {
            let definition: TableDefinition<&[u8], &[u8]> =
                TableDefinition::new(row.namespace().table());
            write
                .open_table(definition)
                .unwrap()
                .insert(row.key(), row.value().unwrap())
                .unwrap();
        }
        write.commit().unwrap();
        drop(database);
        // ADR-0182 layering: the contradiction is between self-consistent
        // rows and the retained receipts, which only the complete walk reads.
        // Startup or, after bounded readiness, the background scrub refuses it.
        let refusal = super::super::bounded_dirty_startup::corruption_refusal(&source.0);
        assert!(refusal.is_some(), "no layer refused the resealed prior");
    }
}

#[test]
fn follower_refuses_invalid_prior_index_even_when_next_command_keeps_its_bytes() {
    for missing in [false, true] {
        let source = TestDatabasePath::new("prefix-unchanged-index-source");
        install_fixture(&source.0);
        let (ports, _receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
        let first = command_fixture_at(1);
        commit_command_fixture(&ports, &first);
        let second = superseding_command_fixture_at(2, 1, &first);
        commit_command_fixture(&ports, &second);
        let path = source.0.with_extension("follower.redb");
        let baseline = bootstrap(&ports, &path);
        // The command changes entity version but leaves indexed fields and
        // covers unchanged, so its independent prefix has no index mutation.
        let third = superseding_command_fixture_at(3, 1, &second);
        commit_command_fixture(&ports, &third);
        let pin = ports.published_changelog_snapshot_v3().unwrap();
        let mut cursor = pin
            .changelog_receipts_v3(baseline.lineage(), baseline.tail())
            .unwrap();
        let mut receipts = Vec::new();
        while let Some(receipt) = cursor.next_receipt().unwrap() {
            assert!(receipts.len() < 16);
            receipts.push(receipt);
        }
        assert!(
            receipts
                .last()
                .unwrap()
                .mutations()
                .iter()
                .all(|m| m.namespace() != N::SecondaryIndexes)
        );
        let frame = ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                baseline.lineage().database_id(),
                baseline.lineage().history_incarnation(),
                baseline.lineage().leadership_epoch().get(),
                baseline.lineage().catalog_digest(),
                baseline.tail().history_hash(),
            )
            .unwrap(),
            receipts,
        )
        .unwrap()
        .encode()
        .unwrap();
        let database = Database::open(&path).unwrap();
        let write = database.begin_write().unwrap();
        {
            let mut indexes = write.open_table(SECONDARY_INDEXES).unwrap();
            let original = indexes
                .get(second.index_key.as_bytes())
                .unwrap()
                .unwrap()
                .value()
                .to_vec();
            if missing {
                indexes.remove(second.index_key.as_bytes()).unwrap();
            } else {
                let decoded = decode_index_entry_v2(&original).unwrap();
                let row = decoded.value();
                let changed = StoredIndexEntryV2::new(
                    row.key().clone(),
                    row.schema_binding().clone(),
                    riffdb_types::CanonicalRecord::new(vec![(
                        riffdb_types::FieldId::new(999).unwrap(),
                        riffdb_types::CanonicalValue::U64(7),
                    )])
                    .unwrap(),
                    row.partition_key().clone(),
                )
                .unwrap();
                let encoded = encode_index_entry_v2(&changed).unwrap();
                indexes
                    .insert(second.index_key.as_bytes(), encoded.as_bytes())
                    .unwrap();
            }
        }
        write.commit().unwrap();
        drop(database);
        if missing {
            // F-137: startup catalog validation refuses a live entity whose
            // required secondary-index row is missing before apply_frame can run.
            let mut session = RedbFollowerStore::open(&path)
                .unwrap()
                .begin_structural_evidence(inputs())
                .unwrap();
            let mut cursor =
                StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
            while let StructuralEvidencePage::Page { findings, next, .. } = session
                .read_structural_evidence(cursor, EvidencePageLimit::new(64).unwrap())
                .unwrap()
            {
                assert!(findings.is_empty(), "{findings:?}");
                cursor = next;
            }
            assert!(
                validate_catalog_history(&mut session).is_err(),
                "missing secondary index must be refused during startup validation"
            );
        } else {
            let mut applier = open_follower(&path);
            assert!(applier.apply_frame(&frame).is_err(), "missing {missing}");
            drop(applier);
            assert_eq!(
                open_follower(&path).journal_tail_history().unwrap(),
                baseline
            );
        }
    }
}

#[test]
fn catalog_refuses_vector_evidence_for_an_undeclared_production_field() {
    let source = TestDatabasePath::new("prefix-vector-catalog");
    let anchor = install_fixture(&source.0);
    let (ports, _receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
    commit_command_fixture(&ports, &command_fixture_at(1));
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = pin
        .changelog_receipts_v3(anchor.lineage(), anchor.tail())
        .unwrap();
    loop {
        let receipt = cursor.next_receipt().unwrap().unwrap();
        if receipt
            .mutations()
            .iter()
            .any(|m| m.namespace() == N::Commits)
        {
            unexpected_vector_mutation(&receipt, 17);
            break;
        }
    }
}

#[test]
fn catalog_refuses_malformed_unindexed_prefix_entity_fields() {
    let source = TestDatabasePath::new("prefix-entity-schema");
    let anchor = install_fixture(&source.0);
    let (ports, _receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
    commit_command_fixture(&ports, &command_fixture_at(1));
    let pin = ports.published_changelog_snapshot_v3().unwrap();
    let mut cursor = pin
        .changelog_receipts_v3(anchor.lineage(), anchor.tail())
        .unwrap();
    let receipt = loop {
        let receipt = cursor.next_receipt().unwrap().unwrap();
        if receipt
            .mutations()
            .iter()
            .any(|m| m.namespace() == N::Commits)
        {
            break receipt;
        }
    };
    let graph = receipt
        .mutations()
        .iter()
        .find(|m| m.namespace() == N::Commits)
        .unwrap();
    let decoded = decode_command_segment_v1(graph.value().unwrap()).unwrap();
    let command = &decoded.value().commands()[0];
    riffdb_catalog::validate_command_prefix_index_images_v1(validated_contract_bundle(), command)
        .unwrap();
    let prefix = command.prefix_evidence().unwrap();
    let offset = prefix
        .mutations()
        .iter()
        .position(|r| r.namespace() == N::Entities)
        .unwrap();
    let mutation = &prefix.mutations()[offset];
    let entity = decode_entity_record_v1(mutation.value().unwrap()).unwrap();
    let entity = entity.value();
    let mut fields = entity.fields().fields().to_vec();
    fields.push((
        riffdb_types::FieldId::new(999).unwrap(),
        riffdb_types::CanonicalValue::U64(9),
    ));
    fields.sort_by_key(|(id, _)| *id);
    let extra = StoredEntityRecordV1::new(
        entity.target().clone(),
        entity.entity_version(),
        entity.schema_binding().contract_version(),
        entity.schema_binding().clone(),
        riffdb_types::CanonicalRecord::new(fields).unwrap(),
    )
    .unwrap();
    let encoded = encode_entity_record_v1(&extra).unwrap();
    let mut rows = prefix.mutations().to_vec();
    rows[offset] = AuthoritativeMutationV3::put(
        N::Entities,
        mutation.key(),
        mutation.expected_hash(),
        encoded.as_bytes(),
    )
    .unwrap();
    let changed = StoredCommandCapsuleV2::from_base_with_entity_transitions(
        command.base().clone(),
        command.index_generation_transitions().to_vec(),
        command.entity_transitions().to_vec(),
    )
    .unwrap()
    .with_prefix_evidence(
        CommandPrefixEvidenceV1::new(prefix.predecessor(), prefix.covered(), rows).unwrap(),
    )
    .unwrap();
    assert!(
        riffdb_catalog::validate_command_prefix_index_images_v1(
            validated_contract_bundle(),
            &changed
        )
        .is_err(),
        "an unindexed, undeclared entity field must fail catalog validation"
    );
}
