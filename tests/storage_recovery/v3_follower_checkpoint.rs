//! The complete path's validated-prefix fast path, proven where it still runs.
//!
//! ADR-0182's bounded dirty path admits every primary startup whose
//! checkpoint loads, so the prefix skip, the sampled prefix windows, the
//! seeded entity chains, and the exact-end prefix-count check run only on a
//! follower's startup, which always takes the complete path.
use super::*;

/// A follower bootstrapped from a source whose validated-prefix checkpoint
/// covers three committed commands. A follower never writes a checkpoint of
/// its own: bootstrap carries the source's, so the source first takes a
/// complete walk (no covering checkpoint) that writes one at S=head. The
/// source path is returned so the follower's sibling file outlives the test.
fn checkpointed_follower(name: &str) -> (TestDatabasePath, PathBuf) {
    let source = TestDatabasePath::new(name);
    install_fixture(&source.0);
    {
        let (ports, _receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
        for ordinal in 1..=3 {
            commit_command_fixture(&ports, &command_fixture_at(ordinal));
        }
    }
    super::super::super::strip_checkpoint_meta(&source.0);
    let (ports, _receiver) = observed_ports(&source.0, RedbCommitProfile::Hardened);
    let path = source.0.with_extension("follower.redb");
    let _ = bootstrap(&ports, &path);
    (source, path)
}

fn follower_session(path: &Path) -> riffdb_storage_redb::RedbStructuralEvidenceSession {
    RedbFollowerStore::open(path)
        .expect("open follower")
        .begin_structural_evidence(inputs())
        .expect("begin follower evidence")
}

#[test]
fn follower_checkpoint_roundtrip_takes_the_sampled_fast_path() {
    let (_source, path) = checkpointed_follower("follower-checkpoint-roundtrip");
    let (_, _, outcome, verified, sampled) =
        super::super::super::complete_session_observing_checkpoint(follower_session(&path));
    assert!(verified, "a follower open must verify its checkpoint");
    assert!(
        sampled > 0,
        "a verified checkpoint with S>0 must execute sampled windows (observed {sampled})"
    );
    drop(outcome);

    super::super::super::strip_checkpoint_meta(&path);
    let (_, _, outcome, verified_full, _) =
        super::super::super::complete_session_observing_checkpoint(follower_session(&path));
    assert!(!verified_full, "an absent checkpoint forces the full walk");
    drop(outcome);

    assert!(
        !super::super::super::checkpoint_meta_present(&path),
        "a follower's full walk writes no checkpoint of its own"
    );
}

#[test]
fn follower_checkpoint_samples_audit_rows_below_the_bound() {
    // S2: audit histories get nonzero below-S sampling, beyond the commit and
    // event classes alone.
    let (_source, path) = checkpointed_follower("follower-audit-sample-windows");
    let (_, _, _outcome, verified, sampled) =
        super::super::super::complete_session_observing_checkpoint(follower_session(&path));
    assert!(verified);
    assert!(
        sampled > 2,
        "audit-class rows must be sampled below the bound (observed {sampled})"
    );
}

#[test]
fn follower_checkpoint_accepts_prefix_only_entities_via_seeded_chains() {
    // Every entity is prefix-only under the follower's S=head checkpoint: the
    // seeded chain carries the fingerprint-verified version but no post-image
    // hash, and the version-only arm must accept it without a false
    // MissingCrossLink.
    let (_source, path) = checkpointed_follower("follower-seeded-chain-prefix-only");
    let (_, _, _outcome, verified, _) =
        super::super::super::complete_session_observing_checkpoint(follower_session(&path));
    assert!(verified, "the S=head checkpoint must verify");
}

/// An under-reported but possible prefix count binds at load. A complete walk
/// (a follower's) refuses it at its exact end. A primary admits the ADR-0182
/// bounded dirty path, which never
/// consumes those counts: the accepted WP-760 boundary, corrected by the next
/// complete walk.
#[test]
fn under_reported_checkpoint_counts_fail_closed_on_the_complete_walk_only() {
    let under_report = |base: &StoredValidatedPrefixCheckpointV1| {
        assert!(
            base.counts().commits_count >= 1,
            "fixture must record a non-empty commits prefix"
        );
        let mut counts = base.counts();
        counts.commits_count = 0;
        StoredValidatedPrefixCheckpointV1::new(
            base.database_id(),
            base.history_incarnation(),
            base.registry_digest(),
            base.checkpoint_commit_sequence(),
            base.audit_sequence_bound(),
            counts,
            base.entity_chain_fingerprint(),
            base.retained(),
            base.previous_checkpoint_hash(),
            0,
        )
        .expect("rehash under-reported counts")
    };

    let walk_end_refuses = |mut session: riffdb_storage_redb::RedbStructuralEvidenceSession| {
        assert!(
            session.checkpoint_verified(),
            "under-reported counts still bind at load; the walk end verifies them"
        );
        let mut cursor =
            StructuralEvidenceCursor::start(session.database_id(), session.open_session_id());
        let limit = EvidencePageLimit::new(64).expect("page limit");
        loop {
            match session.read_structural_evidence(cursor, limit) {
                Ok(StructuralEvidencePage::Page { findings, next, .. }) => {
                    if !findings.is_empty() {
                        break true;
                    }
                    cursor = next;
                }
                Ok(StructuralEvidencePage::ExactEnd(_)) => break false,
                Err(_) => break true,
            }
        }
    };

    let (_source, path) = checkpointed_follower("follower-count-mismatch");
    super::super::super::rewrite_checkpoint(&path, under_report);
    assert!(
        walk_end_refuses(follower_session(&path)),
        "a follower's complete walk refuses an under-reported below-S commits_count"
    );

    // Written at S=head by a complete walk on the current catalog. This release
    // refuses every pre-V3 store (ADR-0399), so the former V1-catalog arm has
    // no store to open.
    let name = "v3-primary-count-mismatch";
    let primary = TestDatabasePath::new(name);
    super::super::super::prepare_command_database(&primary.0);
    let ports = open_operational(RedbStore::open(&primary.0).expect("open primary"));
    commit_command_fixture(&ports, &command_fixture_at(1));
    drop(ports);
    super::super::super::strip_checkpoint_meta(&primary.0);
    drop(super::super::super::complete_startup_pass(
        RedbStore::open(&primary.0).expect("write the S=head checkpoint"),
    ));
    super::super::super::rewrite_checkpoint(&primary.0, under_report);
    let bounded_dirty = super::super::super::startup_path_observation(&primary.0);
    assert!(
        bounded_dirty,
        "{name}: a possible count admits the bounded dirty path, which does not consume it"
    );
}

const WIDE_CHECKPOINT_CONTRACT: &str = r#"
contract WideCheckpoint version 1 {
  entity WideRow {
    key (id: string<3800>)
    field value: u64
  }

  aggregate WideRows {
    root WideRow
    partition_by id
    conflict_key (id)
  }

  row policy WideRowAccess on WideRow {
    allow read when true
  }

  command PutWideRow {
    input idempotency_key: string<128>
    input id: string<3800>
    input value: u64

    idempotency_key idempotency_key
    create WideRow(id) as row
      else WideRowExists { id: id }

    set row.value = value
    return PutWideRowOutcome { row: row }
  }
}
"#;

fn wide_key_string(ordinal: u64) -> String {
    let prefix = format!("wide-row-{ordinal:08}-");
    let pad = 3_750usize.saturating_sub(prefix.len());
    let mut key = String::with_capacity(prefix.len() + pad);
    key.push_str(&prefix);
    key.extend(std::iter::repeat_n('x', pad));
    key
}

fn commit_wide_row_batch(
    ports: &RedbOperationalPorts,
    bundle: &ValidatedContractBundle,
    start_ordinal: u64,
    count: u64,
) {
    let command = bundle
        .bundle()
        .commands()
        .first()
        .expect("WideCheckpoint command");
    let plan = ExecutablePlanRef::new(
        bundle.lineage().clone(),
        bundle.contract_version(),
        bundle.bundle_hash(),
        command.command_id(),
        command.plan_hash(),
    );
    let tenant_scope = TenantScope::Tenant(TenantId::new("tenant-a").expect("tenant"));
    let principal = ActorId::new("principal-a").expect("principal");
    let actor = riffdb_types::AdmittedActorContext::new(
        principal.clone(),
        ActorKind::Human,
        tenant_scope.clone(),
        None,
    );
    let logical_time =
        LogicalTime::new(Timestamp::new(1_700_000_001, 0).expect("logical timestamp"));
    let entity_type_id = EntityTypeId::new(1).expect("entity type");
    let aggregate_type_id = AggregateTypeId::new(1).expect("aggregate type");

    let build_item = |ordinal: u64| {
        let key_text = wide_key_string(ordinal);
        let mut entity_key = EntityKeyBuilder::new(entity_type_id);
        entity_key.push_str(&key_text).expect("entity key");
        let entity_key = entity_key.finish().expect("finish entity key");
        let target = EntityTarget::new(entity_type_id, entity_key).expect("entity target");

        let mut partition = PartitionKeyBuilder::new(aggregate_type_id);
        partition.push_str(&key_text).expect("partition key");
        let partition = partition.finish().expect("finish partition key");
        let partition_hash = hash_partition_key(partition.as_bytes());

        let mut idempotency_digest = [0x61_u8; 32];
        idempotency_digest[..8].copy_from_slice(&ordinal.to_be_bytes());
        let identity = IdempotencyIdentity::new(
            database_id(),
            Environment::new("test").expect("environment"),
            tenant_scope.clone(),
            principal.clone(),
            plan.contract_lineage().clone(),
            plan.command_id(),
            IdempotencyKeyDigest::from_hmac_bytes(
                DigestKeyId::new(1).expect("digest key"),
                idempotency_digest,
            ),
        );
        let request_id =
            RequestId::from_bytes(ordinal_uuid_bytes(0x31, ordinal)).expect("request ID");
        let provenance_id =
            ProvenanceId::from_bytes(ordinal_uuid_bytes(0x51, ordinal)).expect("provenance ID");
        let pending = StoredPendingAdmissionV1::new(
            identity.clone(),
            CanonicalInputHash::from_bytes([0x43; 32]),
            request_id,
            plan.clone(),
            logical_time,
            actor.clone(),
            partition.clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("pending admission")
        .with_lineage_id(catalog_principal().capability_id());

        let entity_fields = CanonicalRecord::new(vec![
            (
                FieldId::new(1).unwrap(),
                CanonicalValue::String(riffdb_types::CanonicalString::new(key_text).expect("str")),
            ),
            (FieldId::new(2).unwrap(), CanonicalValue::U64(ordinal)),
        ])
        .expect("entity fields");
        let snapshot_request =
            SnapshotRequest::new(plan.clone(), vec![target.clone()], Vec::new(), Vec::new())
                .expect("snapshot request");
        let snapshot = ReadSnapshot::new(
            &snapshot_request,
            None,
            vec![EntityObservation::Absent(target.clone())],
            Vec::new(),
            Vec::new(),
        )
        .expect("read snapshot");
        let post_image = EntityPostImage::new(
            target.clone(),
            plan.contract_version(),
            entity_fields.clone(),
        )
        .expect("post image");
        let declared_outcome = DeclaredOutcome::new(
            OutcomeId::new(1).expect("outcome ID"),
            CanonicalRecord::new(vec![(
                FieldId::new(1).unwrap(),
                CanonicalValue::U64(ordinal),
            )])
            .expect("outcome record"),
        )
        .expect("declared outcome");
        let evaluated = riffdb_storage_api::EvaluatedCommand::new(
            &snapshot,
            vec![EntityMutation::Create(post_image)],
            Vec::new(),
            declared_outcome.clone(),
            EvaluationBudget::v1(),
        )
        .expect("evaluated command");
        let context = PreEvaluationCommitContext::new(pending.clone(), partition_hash, Vec::new())
            .expect("commit context");
        let candidates =
            IdempotencyLookupCandidatesV1::new(vec![identity.clone()]).expect("candidates");
        let intent = riffdb_storage_api::CommitIntent::new_for_vacant_terminal_admission(
            context,
            candidates,
            evaluated,
            provenance_id,
        )
        .expect("commit intent");

        let affected_targets = AffectedIndexEpochTargets::new(Vec::new()).expect("empty targets");
        let affected_current =
            AffectedEpochCurrentState::new(&affected_targets, Vec::new()).expect("empty epochs");
        let upper_bound =
            match command_write_set_upper_bound_v1(&intent, &[], &[]).expect("upper bound") {
                EncodedWriteSetUpperBoundResultV1::Fits(bound) => bound,
                EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_) => {
                    panic!("wide row write set must fit")
                }
            };
        let write_plan = CommandWriteSetPlanV1::new(
            &intent,
            affected_targets.clone(),
            affected_current,
            Vec::new(),
            Vec::new(),
            upper_bound,
        )
        .expect("write plan");

        let sequence = CommitSequence::new(ordinal).expect("commit sequence");
        let stored_entity = StoredEntityRecordV1::new(
            target,
            EntityVersion::first(),
            plan.contract_version(),
            DurableKeySchemaBindingV1::from_plan(&plan),
            entity_fields,
        )
        .expect("stored entity");
        let mutation = riffdb_storage_api::CommittedEntityMutationV1::new(
            ExpectedEntityState::Absent,
            stored_entity,
        )
        .expect("committed entity mutation");
        let stored_outcome = StoredOutcomeV1::new(
            identity.clone(),
            sequence,
            request_id,
            plan.clone(),
            pending.canonical_input_hash(),
            actor.clone(),
            logical_time,
            partition.clone(),
            partition_hash,
            Vec::new(),
            declared_outcome.clone(),
            StoredAdmittedProvenanceClaimsV1::default(),
            provenance_id,
            DurabilityMode::Sync,
        )
        .expect("stored outcome")
        .with_lineage_id(pending.lineage_id());
        let provenance = StoredProvenanceRecordV1::new(
            provenance_id,
            sequence,
            identity,
            request_id,
            plan.clone(),
            pending.canonical_input_hash(),
            actor.clone(),
            logical_time,
            partition_hash,
            Vec::new(),
            declared_outcome.outcome_id(),
            vec![AffectedEntityV1::from_record(mutation.post_image())],
            Vec::new(),
            StoredAdmittedProvenanceClaimsV1::default(),
        )
        .expect("provenance");
        let commit = riffdb_storage_api::StoredCommitRecordV1::new(
            sequence,
            request_id,
            plan.clone(),
            pending.canonical_input_hash(),
            actor.clone(),
            logical_time,
            partition_hash,
            Vec::new(),
            StoredReadDependenciesV1::from_live(snapshot.read_dependencies()).expect("deps"),
            vec![
                riffdb_storage_api::CommittedEntityReferenceV2::from_live_mutation(&mutation)
                    .expect("ref")
                    .expect("live ref"),
            ],
            Vec::new(),
            declared_outcome,
            provenance_id,
            Vec::new(),
            DurabilityMode::Sync,
        )
        .expect("commit record");
        let records = AtomicCommandRecordSet::new(
            AssignedCommandSequence::from_assigned(sequence),
            vec![mutation],
            write_plan.clone(),
            stored_outcome,
            provenance,
            commit,
        )
        .expect("record set");
        let audit_principal = catalog_principal();
        let started_audit = ServiceAuditAppendIntentV1::new(
            request_id,
            Timestamp::new(1_700_000_002, 0).expect("started timestamp"),
            ServiceOperationV1::ExecuteCommand,
            ServiceAuditPhaseV1::Started,
            audit_principal.clone(),
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::None,
        )
        .expect("started audit");
        let terminal_audit = ServiceAuditAppendIntentV1::new(
            request_id,
            Timestamp::new(1_700_000_003, 0).expect("terminal timestamp"),
            ServiceOperationV1::ExecuteCommand,
            ServiceAuditPhaseV1::Succeeded,
            audit_principal,
            ServiceIngressKindV1::Grpc,
            ServiceAuditTargetsV1::empty(),
            None,
            ServiceAuditLinkV1::Command {
                commit_sequence: sequence,
                provenance_id,
            },
        )
        .expect("terminal audit");
        let audit_transition =
            riffdb_storage_api::CommandServiceAuditTransitionV1::started_and_terminal(
                started_audit,
                terminal_audit,
            )
            .expect("audit transition");
        (
            intent,
            affected_targets,
            write_plan,
            sequence,
            records,
            audit_transition,
        )
    };

    let mut audits = Vec::with_capacity(usize::try_from(count).unwrap());
    let (intent, affected_targets, write_plan, sequence, records, audit_transition) =
        build_item(start_ordinal);
    let candidate = ports
        .begin_empty_batch()
        .expect("begin batch")
        .begin_candidate(Box::new(intent))
        .expect("begin first candidate");
    let CandidateAdmissionResult::Proceed(candidate) =
        candidate.recheck_admission().expect("recheck")
    else {
        panic!("candidate must proceed");
    };
    let (candidate, _current) = candidate.read_transaction_current().expect("read current");
    let candidate = candidate
        .plan_validated(affected_targets)
        .read_affected_epoch_current()
        .expect("read epochs");
    let CandidateCapacityResult::Reserved(candidate) =
        candidate.reserve_capacity(write_plan).expect("reserve")
    else {
        panic!("candidate must reserve");
    };
    let candidate = candidate.assign_sequence().expect("assign");
    assert_eq!(candidate.assignment().assigned(), sequence);
    let mut batch = candidate.stage(records).expect("stage");
    audits.push(audit_transition);

    for ordinal in (start_ordinal + 1)..(start_ordinal + count) {
        let (intent, affected_targets, write_plan, sequence, records, audit_transition) =
            build_item(ordinal);
        let CandidateStartResult::Started(candidate) = batch
            .begin_candidate(Box::new(intent))
            .expect("begin next candidate")
        else {
            panic!("bounded wide batch must fit");
        };
        let CandidateAdmissionResult::Proceed(candidate) =
            candidate.recheck_admission().expect("recheck")
        else {
            panic!("candidate must proceed");
        };
        let (candidate, _current) = candidate.read_transaction_current().expect("read current");
        let candidate = candidate
            .plan_validated(affected_targets)
            .read_affected_epoch_current()
            .expect("read epochs");
        let CandidateCapacityResult::Reserved(candidate) =
            candidate.reserve_capacity(write_plan).expect("reserve")
        else {
            panic!("candidate must reserve");
        };
        let candidate = candidate.assign_sequence().expect("assign");
        assert_eq!(candidate.assignment().assigned(), sequence);
        batch = candidate.stage(records).expect("stage");
        audits.push(audit_transition);
    }
    batch
        .commit_with_service_audit_transitions(DurabilityMode::Sync, audits)
        .expect("commit wide row batch");
}

/// Regression for a Standard-profile follower receiving a valid V3 receipt
/// whose encoded length exceeds `MAX_JOURNAL_FRAME_BYTES` (16 MiB) while
/// fitting `MAX_CHANGELOG_FRAME_BYTES` (32 MiB) — such as a primary's
/// `ValidatedPrefixCheckpoint` receipt emitted after full validation on a
/// large store. The follower must drain its journal, apply the oversized
/// receipt via the Hardened fallback path, advance its journal anchor, and
/// resume normal journaled replication cleanly across reopen (ADR-0422 D2).
// req: REP-002, REP-006, REC-001
#[test]
fn standard_follower_applies_oversized_validated_prefix_checkpoint_receipt_and_resumes_journal() {
    let source = TestDatabasePath::new("follower-oversized-checkpoint-receipt");
    let bundle = ValidatedContractBundle::from_compiler_bundle(
        riffdb_contract_compiler::compile_contract_source(WIDE_CHECKPOINT_CONTRACT)
            .expect("compile wide checkpoint contract"),
    )
    .expect("validate wide checkpoint bundle");
    let stored_bundle = bundle.to_stored().expect("stored wide bundle");

    let mut store = RedbStore::open(&source.0).expect("open primary");
    store
        .initialize_database(database_id())
        .expect("initialize primary");
    let mut ports = open_operational(store);
    let activation = ports
        .activate_catalog(&CatalogActivationIntentV1::new(
            None,
            stored_bundle.clone(),
            RequestId::from_bytes(uuid_bytes(0x76)).expect("catalog request"),
            catalog_principal(),
            Timestamp::new(1_700_000_000, 0).expect("catalog timestamp"),
            None,
        ))
        .expect("activate wide contract");
    assert!(matches!(
        activation,
        CatalogActivationResult::Activated { .. }
    ));

    // Commit 2,304 wide-keyed entities (36 batches of 64) so the primary's
    // `ValidatedPrefixCheckpoint` receipt exceeds 16 MiB (`MAX_JOURNAL_FRAME_BYTES`)
    // while remaining under 32 MiB (`MAX_CHANGELOG_FRAME_BYTES`).
    let batch_size = 64_u64;
    let batches = 36_u64;
    for batch_idx in 0..batches {
        commit_wide_row_batch(&ports, &bundle, 1 + batch_idx * batch_size, batch_size);
    }

    let follower = source.0.with_extension("follower.redb");
    let baseline = bootstrap(&ports, &follower);

    // Commit one normal command after bootstrap so the Standard follower has
    // an active journaled frame that `drain_journal()` must drain right before
    // the oversized Hardened fallback runs.
    let pre_checkpoint_ordinal = 1 + batches * batch_size;
    commit_wide_row_batch(&ports, &bundle, pre_checkpoint_ordinal, 1);

    // Emit a genuine `ValidatedPrefixCheckpoint` V3 receipt > 16 MiB on the
    // primary (reproducing a promoted primary's startup checkpoint receipt on
    // a store with many entity chain heads).
    assert!(
        ports
            .write_validated_prefix_checkpoint()
            .expect("write oversized validated prefix checkpoint"),
        "expected primary to write a new ValidatedPrefixCheckpoint receipt"
    );

    // Commit one normal follow-up write after the oversized checkpoint so the
    // Standard follower proves it resumes normal journaled replication cleanly.
    let followup_ordinal = pre_checkpoint_ordinal + 1;
    commit_wide_row_batch(&ports, &bundle, followup_ordinal, 1);

    let pin = ports.published_changelog_snapshot_v3().expect("pin");
    let final_primary_history = pin.authoritative_state_v3().expect("state").history();
    let mut cursor = pin
        .changelog_receipts_v3(baseline.lineage(), baseline.tail())
        .expect("cursor");
    let mut receipts = Vec::new();
    while let Some(receipt) = cursor.next_receipt().expect("next receipt") {
        receipts.push(receipt);
    }
    drop(cursor);
    drop(pin);
    drop(ports);

    let oversized_checkpoint = receipts
        .iter()
        .find(|receipt| receipt.attribution() == ChangelogAttributionV3::ValidatedPrefixCheckpoint)
        .expect("expected a ValidatedPrefixCheckpoint receipt");
    let oversized_len = oversized_checkpoint.encoded_len().expect("encoded len");
    assert!(
        oversized_len > 16 * 1024 * 1024 && oversized_len <= MAX_CHANGELOG_FRAME_BYTES,
        "checkpoint receipt must lie in (16 MiB, 32 MiB], got {oversized_len} bytes"
    );
    assert_eq!(
        receipts.last().expect("last receipt").attribution(),
        ChangelogAttributionV3::DirectApplicationOrServiceAuditGroup,
        "follow-up command receipt must follow the oversized checkpoint receipt"
    );

    let lineage = baseline.lineage();
    let mut prior_frame_hash = baseline.tail().history_hash();
    let mut frames = Vec::with_capacity(receipts.len());
    for receipt in &receipts {
        let encoded = ChangelogFrameV3::new(
            ChangelogFrameBindingV3::new(
                lineage.database_id(),
                lineage.history_incarnation(),
                lineage.leadership_epoch().get(),
                lineage.catalog_digest(),
                prior_frame_hash,
            )
            .expect("frame binding"),
            vec![receipt.clone()],
        )
        .expect("frame")
        .encode()
        .expect("encode frame");
        prior_frame_hash = *encoded.last_chunk::<32>().expect("frame checksum");
        frames.push((receipt.attribution(), encoded));
    }

    // Apply every frame in order to a production-default Standard follower.
    let mut applier = open_follower(&follower);
    let mut last_applied = baseline.tail();
    for (attribution, frame) in &frames {
        last_applied = applier.apply_frame(frame).unwrap_or_else(|error| {
            panic!(
                "Standard follower must apply {attribution:?} frame ({} bytes): {error:?}",
                frame.len()
            )
        });
    }
    assert_eq!(last_applied, final_primary_history.tail());
    drop(applier);

    // Full structural validation + journal recovery on reopen must succeed.
    let reopened = open_follower(&follower);
    assert_eq!(
        reopened.journal_tail_history().expect("reopened history"),
        final_primary_history
    );
    assert_eq!(
        reopened.materialized_position().expect("materialized"),
        final_primary_history.tail()
    );
}
