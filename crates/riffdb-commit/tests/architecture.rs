//! Dependency and authority checks for the commit orchestration boundary.

use std::{fs, path::PathBuf};

const LOCKFILE: &str = include_str!("../../../Cargo.lock");
const MANIFEST: &str = include_str!("../Cargo.toml");
const AUDIT_SOURCE: &str = include_str!("../src/audit.rs");
const AUDIT_EXECUTOR_SOURCE: &str = include_str!("../src/audit_executor.rs");
const COMMAND_ADMISSION_SOURCE: &str = include_str!("../src/command_admission.rs");
const COMMAND_ATTEMPT_SOURCE: &str = include_str!("../src/command_attempt.rs");
const COMMAND_EXECUTION_SOURCE: &str = include_str!("../src/command_execution.rs");
const COMMAND_INDEX_SOURCE: &str = include_str!("../src/command_index.rs");
const COMMAND_RECORDS_SOURCE: &str = include_str!("../src/command_records.rs");
const COMMAND_VALIDATION_SOURCE: &str = include_str!("../src/command_validation.rs");
const COMMAND_PREPARATION_SOURCE: &str = include_str!("../src/command_preparation.rs");
const COORDINATOR_TIME_SOURCE: &str = include_str!("../src/coordinator_time.rs");
const LIB_SOURCE: &str = include_str!("../src/lib.rs");
const CLOCK_SOURCE: &str = include_str!("../src/clock.rs");
const INITIALIZATION_SOURCE: &str = include_str!("../src/initialization.rs");
const MIGRATION_SOURCE: &str = include_str!("../src/migration.rs");
const NOTIFICATION_SOURCE: &str = include_str!("../src/notification.rs");
const OUTCOME_SOURCE: &str = include_str!("../src/outcome.rs");
const PROVENANCE_SOURCE: &str = include_str!("../src/provenance.rs");
const SHARED_POOL_SOURCE: &str = include_str!("../src/shared_pool.rs");

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn production_dependency_owners(dependency: &str) -> Vec<String> {
    let root = crate_root();
    let crates = root.parent().expect("workspace crates directory");
    let mut owners = fs::read_dir(crates)
        .expect("read workspace crates")
        .filter_map(|entry| {
            let path = entry.expect("crate entry").path();
            let manifest = fs::read_to_string(path.join("Cargo.toml")).ok()?;
            let owns_dependency = manifest
                .lines()
                .skip_while(|line| *line != "[dependencies]")
                .skip(1)
                .take_while(|line| !line.starts_with('['))
                .filter_map(|line| line.split_once('=').map(|(name, _)| name.trim()))
                .any(|name| name == dependency);
            owns_dependency.then(|| {
                path.file_name()
                    .expect("crate directory name")
                    .to_string_lossy()
                    .into_owned()
            })
        })
        .collect::<Vec<_>>();
    owners.sort();
    owners
}

fn manifest_section(header: &str) -> &str {
    MANIFEST
        .split_once(header)
        .map(|(_, remainder)| remainder)
        .and_then(|remainder| remainder.split_once("\n[").map(|(section, _)| section))
        .unwrap_or_else(|| panic!("manifest section {header}"))
}

fn riffdb_dependencies(section: &str) -> Vec<&str> {
    section
        .lines()
        .filter_map(|line| line.split_once(" = ").map(|(name, _)| name))
        .filter(|name| name.starts_with("riffdb-"))
        .collect()
}

fn production_source(source: &str) -> &str {
    source
        .split_once("\n#[cfg(test)]\nmod tests")
        .map_or(source, |(production, _)| production)
}

fn rust_sources(root: PathBuf) -> Vec<PathBuf> {
    let mut pending = vec![root];
    let mut sources = Vec::new();
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(path).expect("read source directory") {
            let path = entry.expect("source entry").path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                sources.push(path);
            }
        }
    }
    sources.sort();
    sources
}

#[test]
fn migration_mutation_and_cutover_calls_are_commit_owned() {
    for required in [
        "pub struct MigrationCoordinator;",
        "MigrationRowMutation::new(",
        "MigrationBatch::new(",
        ".apply_migration_batch(batch)",
        ".finalize_migration(",
        "MigrationCutover::new(",
    ] {
        assert!(
            MIGRATION_SOURCE.contains(required),
            "migration coordinator is missing authority boundary {required}"
        );
    }

    let root = crate_root();
    let workspace = root.parent().expect("workspace crates directory");
    for crate_entry in fs::read_dir(workspace).expect("read workspace crates") {
        let crate_path = crate_entry.expect("crate entry").path();
        let Some(crate_name) = crate_path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let source_root = crate_path.join("src");
        if !source_root.is_dir() {
            continue;
        }
        for path in rust_sources(source_root) {
            let source = fs::read_to_string(&path).expect("production source is UTF-8");
            if source.contains("MigrationBatch::new(")
                || source.contains("MigrationRowMutation::new(")
            {
                assert_eq!(
                    crate_name,
                    "riffdb-commit",
                    "batch construction in {}",
                    path.display()
                );
            }
            if source.contains(".apply_migration_batch(batch)")
                || source.contains(".finalize_migration(MigrationCutover::new(")
            {
                assert_eq!(
                    crate_name,
                    "riffdb-commit",
                    "migration mutation call in {}",
                    path.display()
                );
            }
        }
    }
}

fn braced_item_body<'a>(source: &'a str, declaration: &str) -> &'a str {
    let remainder = source
        .split_once(declaration)
        .unwrap_or_else(|| panic!("missing declaration {declaration}"))
        .1;
    let mut brace_depth = 1_usize;

    for (offset, character) in remainder.char_indices() {
        match character {
            '{' => brace_depth += 1,
            '}' => {
                brace_depth -= 1;
                if brace_depth == 0 {
                    return &remainder[..offset];
                }
            }
            _ => {}
        }
    }

    panic!("unterminated declaration {declaration}");
}

fn function_body<'a>(source: &'a str, signature: &str) -> &'a str {
    let remainder = source
        .split_once(signature)
        .unwrap_or_else(|| panic!("missing signature {signature}"))
        .1;
    let opening = remainder
        .find('{')
        .unwrap_or_else(|| panic!("missing body for {signature}"));
    braced_item_body(&remainder[opening..], "{")
}

fn top_level_enum_variant_names(source: &str, declaration: &str) -> Vec<String> {
    let body = braced_item_body(source, declaration);
    let stripped: String = body
        .lines()
        .filter(|line| !line.trim_start().starts_with("//"))
        .map(|line| format!("{line}\n"))
        .collect();
    let body = stripped.as_str();
    let mut variants = Vec::new();
    let mut segment_start = 0;
    let mut delimiter_depth = 0_usize;

    for (offset, character) in body.char_indices() {
        match character {
            '(' | '[' | '{' => delimiter_depth += 1,
            ')' | ']' | '}' => delimiter_depth -= 1,
            ',' if delimiter_depth == 0 => {
                let segment = &body[segment_start..offset];
                let declaration = segment
                    .lines()
                    .map(str::trim)
                    .find(|line| !line.is_empty())
                    .expect("enum variant declaration");
                let name = declaration
                    .chars()
                    .take_while(|character| character.is_ascii_alphanumeric() || *character == '_')
                    .collect::<String>();
                assert!(!name.is_empty(), "enum variant name");
                variants.push(name);
                segment_start = offset + character.len_utf8();
            }
            _ => {}
        }
    }

    assert!(
        body[segment_start..].trim().is_empty(),
        "enum variants must retain trailing commas"
    );
    variants
}

#[test]
fn command_validation_seals_one_exact_attempt_before_index_or_record_authority() {
    let production = production_source(COMMAND_VALIDATION_SOURCE);
    let attempt_production = COMMAND_ATTEMPT_SOURCE
        .split_once("\n#[cfg(test)]\nimpl EvaluatedCommandAttempt")
        .map_or(COMMAND_ATTEMPT_SOURCE, |(production, _)| production);

    assert!(attempt_production.contains("pub(crate) struct EvaluatedCommandAttempt"));
    assert!(attempt_production.contains("fn has_exact_semantic_join(&self) -> bool"));
    assert!(attempt_production.contains("snapshot_matches_request(&self.state.snapshot_request"));
    assert!(
        attempt_production
            .contains("snapshot.validation_request() == *self.evaluated.validation_request()")
    );
    assert!(
        attempt_production
            .contains("snapshot.read_dependencies() == self.evaluated.read_dependencies()")
    );
    assert!(
        !attempt_production
            .contains("EvaluatedCommandAttempt {\n    /// Consumes the attempt into")
    );
    assert!(!attempt_production.contains("pub(super) fn into_parts("));
    assert!(!attempt_production.contains("into_retry_state"));
    for required in [
        "pub(super) struct ProvenanceBoundCommandAttempt",
        "attempt: EvaluatedCommandAttempt",
        "intent: CommitIntent",
        "pub(super) fn bind_provenance(",
        "CommitIntent::new(",
        "pub(super) fn storage_intent(&self) -> Box<CommitIntent>",
        "Box::new(self.intent.clone())",
        "self.intent.evaluated() == self.attempt.evaluated()",
        "pub(super) fn reject_storage_and_rollback<C>(",
        "let abandoned = candidate.reject(reason)",
        "let (prior, storage_intent) = abandoned.into_parts()",
        "let intent_matches = *storage_intent == self.intent",
        "drop(prior)",
        "drop(storage_intent)",
        "self.finish_after_candidate_rollback(intent_matches, reason)",
        "pub(super) enum RolledBackCandidateDisposition",
        "CandidateValidationRejection::CommitCheckArithmeticFault",
        "ExecutionFaultAttempt::Arithmetic",
        "RolledBackCandidateDisposition::Retry {",
        "state: Box::new(state)",
    ] {
        assert!(
            attempt_production.contains(required),
            "missing provenance-bound rollback mechanism {required}"
        );
    }
    assert!(attempt_production.contains("pub(crate) enum ExecutionFaultAttempt"));
    assert!(attempt_production.contains("Arithmetic {"));
    assert!(attempt_production.contains("ResourceLimit {"));
    assert!(!attempt_production.contains("code: ExecutionFailureCode"));

    for required in [
        "pub(super) struct CheckedCandidateSeal",
        "pub(super) struct CheckedValidatedCommand<C>",
        "attempt: ProvenanceBoundCommandAttempt",
        "current: MaterializedTransactionCurrentState",
        "pub(super) enum CommandCandidateChainStart<S>",
        "pub(super) struct BoundCommandCandidateStateRead<S>",
        "pub(super) fn begin_bound_command_candidate<P>(",
        "let empty = match port.begin_empty_batch()",
        "let candidate = match empty.begin_candidate(attempt.storage_intent())",
        "let rechecked = match candidate.recheck_admission()",
        "pub(super) enum TransactionCurrentAttemptDecision<C>",
        "Ready(CheckedTransactionCurrentAttempt<C>)",
        "DependencyChanged(CheckedDependencyChangedAttempt<C>)",
        "pub(super) struct CheckedTransactionCurrentAttempt<C>",
        "pub(super) fn read_transaction_current(",
        "let (candidate, current) = match state_read.read_transaction_current()",
        "dependencies != *attempt.evaluated().read_dependencies()",
        ".materialized_snapshot()",
        ".materialize_transaction_current(current)",
        "pub(super) fn validate_checked_transaction_current<C>(",
        "checked_current: CheckedTransactionCurrentAttempt<C>",
        "let CheckedTransactionCurrentAttempt {",
        "if !attempt.has_exact_semantic_join()",
        "CheckedCandidateSeal::after_successful_validation()",
        "pub(super) struct CheckedCandidateRejection<C>",
        "self.attempt\n            .reject_storage_and_rollback(self.candidate, self.reason)",
        "pub(super) fn plan_validated(",
        "let candidate = candidate.plan_validated(affected_targets)",
    ] {
        assert!(
            production.contains(required),
            "missing checked-attempt mechanism {required}"
        );
    }
    assert!(
        !production.contains("pub(super) fn recheck_transaction_current_attempt("),
        "no detached attempt/current recheck entrypoint may exist"
    );
    for sole_call in [
        "port.begin_empty_batch()",
        "empty.begin_candidate(attempt.storage_intent())",
        "candidate.recheck_admission()",
        "candidate.plan_validated(affected_targets)",
        "state_read.read_transaction_current()",
    ] {
        assert_eq!(
            production.matches(sole_call).count(),
            1,
            "checked storage progression must retain one reviewed call site: {sole_call}"
        );
    }
    let checked_entry = production
        .split_once("pub(super) fn read_transaction_current(")
        .and_then(|(_, rest)| {
            rest.split_once("\n    }\n}\n\n/// Closed result of validating")
                .map(|(body, _)| body)
        })
        .expect("bound storage-current checked entrypoint");
    let dependencies = checked_entry
        .find("dependencies_from_current(&current)")
        .expect("dependency comparison");
    let raw_recheck = checked_entry
        .find(".materialize_transaction_current(current)")
        .expect("exact attempt raw recheck");
    assert!(dependencies < raw_recheck);
    let bound_fields = production
        .split_once("pub(super) struct BoundCommandCandidateStateRead<S> {")
        .and_then(|(_, rest)| rest.split_once("\n}").map(|(fields, _)| fields))
        .expect("bound candidate fields");
    assert!(
        bound_fields.find("state_read: S").expect("storage state")
            < bound_fields
                .find("attempt: ProvenanceBoundCommandAttempt")
                .expect("attempt lease"),
        "storage state must drop before the attempt releases its conflict lease"
    );
    let checked_fields = production
        .split_once("pub(super) struct CheckedTransactionCurrentAttempt<C> {")
        .and_then(|(_, rest)| rest.split_once("\n}").map(|(fields, _)| fields))
        .expect("checked current fields");
    assert!(
        checked_fields
            .find("candidate: C")
            .expect("storage candidate")
            < checked_fields
                .find("attempt: ProvenanceBoundCommandAttempt")
                .expect("attempt lease")
    );
    let seal_impl = production
        .split_once("impl CheckedCandidateSeal {")
        .and_then(|(_, rest)| {
            rest.split_once("\n}\n\n/// Exact validated values")
                .map(|(body, _)| body)
        })
        .expect("checked seal implementation");
    assert_eq!(seal_impl.matches("Self { _private: () }").count(), 1);
    let rejection = attempt_production
        .split_once("pub(super) fn reject_storage_and_rollback<C>(")
        .and_then(|(_, rest)| {
            rest.split_once("\n    fn finish_after_candidate_rollback")
                .map(|(body, _)| body)
        })
        .expect("provenance-bound rejection rollback");
    let drop_prior = rejection
        .find("drop(prior)")
        .expect("drop prior transaction");
    let drop_intent = rejection
        .find("drop(storage_intent)")
        .expect("drop storage intent");
    let recover_retry = rejection
        .find("self.finish_after_candidate_rollback")
        .expect("select rolled-back disposition");
    assert!(drop_prior < drop_intent);
    assert!(drop_intent < recover_retry);

    let value_source = production
        .split_once("struct TransactionCurrentValues {")
        .and_then(|(_, rest)| rest.split_once("\n}").map(|(body, _)| body))
        .expect("owned transaction-current value source");
    for forbidden in [
        "&'",
        "TransactionCurrentState",
        "EvaluatedCommandAttempt",
        "Awaiting",
    ] {
        assert!(!value_source.contains(forbidden));
    }
    let materializer = production
        .split_once("fn materialize_current_entity_record(")
        .and_then(|(_, rest)| {
            rest.split_once("\nfn validate_exact_record(")
                .map(|(body, _)| body)
        })
        .expect("current-record materializer");
    assert!(materializer.contains("record.schema_binding().matches_plan(plan)"));
    assert!(!materializer.contains("None if field.value_type().is_optional()"));

    let binding_materializer = production
        .split_once("fn materialize_current_entity_record_for_binding(")
        .and_then(|(_, rest)| {
            rest.split_once("\nfn validate_post_image_and_project_binding(")
                .map(|(body, _)| body)
        })
        .expect("binding-scoped current-record materializer");
    assert!(binding_materializer.contains("record.schema_binding() != expected_binding"));
    assert!(!binding_materializer.contains("None if field.value_type().is_optional()"));

    let validation = production
        .split_once("fn validate_transaction_current_command_parts(")
        .and_then(|(_, rest)| {
            rest.split_once("\nfn validate_identity_positions_and_output")
                .map(|(body, _)| body)
        })
        .expect("pure validation core");
    let identity = validation
        .find("validate_identity_positions_and_output(")
        .expect("identity validation");
    let zero_branch = validation
        .find("if evaluated.mutations().is_empty()")
        .expect("zero-mutation branch");
    let coverage = validation
        .find("prove_mutation_coverage(")
        .expect("nonzero coverage");
    let evaluator = validation
        .find("evaluate_commit_checks(")
        .expect("commit-check evaluator");
    assert!(identity < zero_branch);
    assert!(zero_branch < coverage);
    assert!(coverage < evaluator);
    assert_eq!(production.matches("evaluate_commit_checks(").count(), 1);

    for required in [
        "plan.execution_class() != ExecutionClass::IdempotentMutation",
        // ADR-0107/ADR-0126 checked deletes are the only command path allowed
        // to carry range dependencies. Validation still derives the exact
        // reverse-index prefixes and cascade bounds itself, from the one
        // input-derived proof the attempt retains; accepting caller-selected
        // ranges would create storage authority.
        "derive_delete_ranges(resolved, facts)",
        "request.range_targets() != expected_ranges",
        "current.ranges().len() != expected_ranges.len()",
        "target != observation.target()",
        "validate_evaluated_output(",
        "validate_post_image_and_project_binding(",
        "materialize_current_entity_record(",
        // ADR-0107 collection slots resolve against the exact normalized input
        // through the pure invariant evaluator. The proof is derived once per
        // attempt rather than re-derived here, so validation must prove the
        // supplied facts are bound to this exact plan and input before using
        // them. This is semantic validation, not a second admission or storage
        // authority.
        "facts.matches_command(resolved.plan(), normalized_input)",
        "struct TransactionCurrentValues",
        "input: CanonicalRecord",
        "bindings: Box<[Option<PositionedBindingRecord>]>",
        "roots: Box<[PositionedRootRecord]>",
        "record.schema_binding().matches_plan(plan)",
    ] {
        assert!(
            production.contains(required),
            "command validation is missing reviewed mechanism {required}"
        );
    }
    for forbidden in [
        "execute_command(",
        "SnapshotReader",
        "StorageEngine",
        "ApplicationTransaction",
        "SystemTime",
        "Instant::now",
        "std::fs",
        "std::net",
        "getrandom",
        "rand::",
        "async fn",
        ".await",
        "reserve_sequence",
    ] {
        assert!(
            !production.contains(forbidden),
            "command validation gained forbidden authority through {forbidden}"
        );
    }

    assert!(LIB_SOURCE.contains("mod command_validation;"));
    assert!(!LIB_SOURCE.contains("pub mod command_validation"));
    assert!(!LIB_SOURCE.contains("pub use command_validation"));
}

#[test]
fn command_index_derivation_preserves_the_sealed_storage_progression_chain() {
    let production = production_source(COMMAND_INDEX_SOURCE);

    for required in [
        "pub(super) struct CheckedCommitCandidate",
        "authority: CheckedAttemptAuthority",
        "struct CheckedAttemptAuthority<S>(Box<CheckedValidatedCommand<S>>)",
        "attempt.has_exact_semantic_join() && intent == attempt.commit_intent()",
        "pub(super) const fn exact_intent(&self) -> &CommitIntent",
        "pub(super) fn derive_checked_command_indexes<C>(",
        "checked: CheckedValidatedCommand<C>",
        "checked.mutation_positions()",
        "let checked = checked.plan_validated(derived.affected_targets.clone())",
        "pub(super) fn read_affected_epoch_current(",
        "match checked.read_affected_epoch_current()",
        "pub(super) fn reserve_capacity(self)",
        "fn prepare_sequence_free_write_set(",
        "let shape = match ValidatedCommandWriteSetShapeV1::new_with_cascade_reserve(",
        "fn classify_sequence_free_write_set_sizing(",
        "Ok(EncodedWriteSetUpperBoundResultV1::Fits(bound))",
        "EncodedWriteSetUpperBoundResultV1::ExceedsAcceptedAggregateCap(_codec_origin)",
        "Err(_) => SequenceFreeWriteSetSizing::Integrity",
        "return CheckedReserveDecision::OwnWriteSetExceedsCap",
        "match checked.reserve_capacity(write_plan)",
        "checked.capacity_reserved().write_plan() == &expected_write_plan",
        "pub(super) fn assign_sequence(self)",
        "match checked.assign_sequence()",
        "checked.sequence_assigned().write_plan() == &expected_write_plan",
        "pub(super) fn stage(",
        "match checked.stage(records)",
        "fn derive_grammar_v1_indexes(",
        "evaluated.mutations().is_empty()",
        "IndexEntryMutationV1::Delete(old_key)",
        "IndexEntryMutationV1::Put(",
        "fn covered_values(",
        // Cover derivation is sealed once in riffdb-contract-ir and shared with
        // the migration rebuild path, exactly as index-key lowering already is.
        "riffdb_contract_ir::encode_operational_index_cover_v1(index, record)",
        "encode_index(&new_values",
        "encode_index_prefix(values)",
        "IndexRangePrefixBuilder::new(index.id())",
        "storage.index_id() != ir_prefix.index_id() || storage.as_bytes() != ir_prefix.as_bytes()",
        "PartitionIndexTarget::new(partition.clone(), index.id())",
        "MAX_INDEX_DELTAS",
        "MAX_AFFECTED_INDEX_EPOCH_TARGETS",
        "MAX_COMMAND_READ_TARGETS",
        "MAX_INDEX_VALIDATION_POSITIONS",
        "MAX_INDEX_WORK_UNITS",
        "MAX_READ_SNAPSHOT_BYTES",
        "CommandIndexError::internal_defect()",
    ] {
        assert!(
            production.contains(required),
            "sealed command-index derivation is missing {required}"
        );
    }

    let semantic_validation = production
        .find("let shape = match ValidatedCommandWriteSetShapeV1::new_with_cascade_reserve(")
        .expect("sequence-free semantic shape validation");
    let codec_sizing = production
        .find("command_write_set_upper_bound_with_audits_v1(")
        .expect("sequence-free codec sizing");
    let frozen_plan = production
        .find("CommandWriteSetPlanV1::from_validated_shape(shape, bound)")
        .expect("frozen write plan construction");
    assert!(semantic_validation < codec_sizing && codec_sizing < frozen_plan);
    let sequence_free_preparation = production
        .find("let write_plan = match prepare_sequence_free_write_set(")
        .expect("sequence-free write-plan preparation");
    let storage_reservation = production
        .find("match checked.reserve_capacity(write_plan)")
        .expect("storage capacity reservation");
    assert!(sequence_free_preparation < storage_reservation);
    let capacity_branch = production
        .split_once("SequenceFreeWriteSetPreparation::CapacityUnavailable => {")
        .and_then(|(_, remainder)| {
            remainder.split_once("SequenceFreeWriteSetPreparation::Integrity => {")
        })
        .map(|(body, _)| body)
        .expect("origin-specific sequence-free capacity branch");
    assert!(capacity_branch.contains("drop(checked);"));
    assert!(capacity_branch.contains("return CheckedReserveDecision::OwnWriteSetExceedsCap;"));
    assert!(!capacity_branch.contains("checked.reserve_capacity"));
    assert!(!production.contains("fn exact_mutation_positions("));
    for sole_call in [
        "checked.plan_validated(derived.affected_targets.clone())",
        "checked.read_affected_epoch_current()",
        "checked.reserve_capacity(write_plan)",
        "checked.assign_sequence()",
        "checked.stage(records)",
    ] {
        assert_eq!(
            production.matches(sole_call).count(),
            1,
            "sealed index carrier must retain one reviewed progression call: {sole_call}"
        );
    }
    for forbidden in [
        "pub(crate)",
        "pub fn ",
        "pub struct ",
        "pub enum ",
        "ApplicationTransaction",
        "StorageEngine",
        "SnapshotReader",
        ".begin_candidate(",
        ".recheck_admission(",
        ".read_transaction_current(",
        ".commit(",
        "async fn",
        ".await;",
        "ResourceLimit",
    ] {
        assert!(
            !production.contains(forbidden),
            "sealed command-index derivation gained forbidden authority through {forbidden}"
        );
    }
    assert!(LIB_SOURCE.contains("mod command_index;"));
    assert!(!LIB_SOURCE.contains("pub mod command_index"));
    assert!(!LIB_SOURCE.contains("pub use command_index"));
}

#[test]
fn production_group_collection_uses_no_submillisecond_tokio_timer() {
    let production = production_source(AUDIT_EXECUTOR_SOURCE);

    for forbidden in [
        "COMMAND_GROUP_WINDOW",
        "IDEMPOTENCY_INSPECTION_GROUP_WINDOW",
        "tokio::time::timeout_at",
        ".enable_all()",
        "MAX_GROUP_WAIT_MICROSECONDS",
        "tokio::time::timeout",
        "tokio::time::interval",
    ] {
        assert!(
            !production.contains(forbidden),
            "production grouping retained forbidden timer-wheel mechanism {forbidden}"
        );
    }
    for required in [
        "receiver.recv().await",
        "receiver.try_recv()",
        "OLDEST_GROUPABLE_TRANSITION_MAX_AGE",
        "collect_until_group_deadline(",
        "collect_until_coalesce_deadline(",
        "std::hint::spin_loop()",
        "CommitGroupDispatchReason::QueueDrained",
    ] {
        assert!(
            production.contains(required),
            "bounded grouping is missing reviewed mechanism {required}"
        );
    }
    assert!(
        SHARED_POOL_SOURCE.contains(".enable_time()"),
        "shared coordinator runtime lost the reviewed `.enable_time()` surface"
    );
    assert!(
        production.contains("self.monotonic_clock.sleep_until(")
            || production.contains("clock.sleep_until("),
        "bounded grouping does not wait through the reviewed monotonic-time port"
    );
    assert!(
        COORDINATOR_TIME_SOURCE.contains("tokio::time::sleep_until"),
        "release wall-time implementation lost the reviewed Tokio deadline mechanism"
    );
}

#[test]
fn transaction_local_serial_group_reuses_one_writer_transaction_from_snapshot_to_commit() {
    let body = function_body(
        production_source(COMMAND_EXECUTION_SOURCE),
        "async fn drive_transaction_local_serial_pending_group<P>(",
    );

    assert_eq!(
        body.matches("port.begin_empty_batch()").count(),
        1,
        "a serial group must open exactly one private writer transaction"
    );
    assert!(
        body.contains("stage_first_evaluated_command_on_empty("),
        "the first command must stage on the transaction that supplied its snapshot"
    );
    let snapshot = body
        .find("first.read_transaction_local_discovery(&empty)")
        .expect("first transaction-local snapshot");
    let first_stage = body
        .find("stage_first_evaluated_command_on_empty(")
        .expect("first staging on retained empty transaction");
    assert!(snapshot < first_stage);
    assert!(
        !body.contains("    empty.rollback();\n    let first = match"),
        "the successful initial snapshot must not discard its writer transaction"
    );
}

#[test]
fn durable_graph_construction_requires_checked_input_and_retains_attempt_through_commit() {
    let production = production_source(COMMAND_RECORDS_SOURCE);
    for required in [
        "struct CheckedRecordGraphInput",
        "fn from_assigned_candidate<S>(",
        "candidate: &mut CheckedCommitCandidate<S>",
        "if !candidate.matches_intent(write_plan.intent())",
        "fn build_atomic_command_record_set(\n    input: CheckedRecordGraphInput,",
        "pub(super) fn build_and_stage_checked_candidate<S>",
        "candidate: CheckedCommitCandidate<S>",
        "let records = match build_atomic_command_record_set(input, durability_mode)",
        "drop(candidate)",
        "match candidate.stage(records)",
        "S::Prior: EmptyCommandBatch",
        "CheckedCandidateStage::StorageFailure(error)\n            if error.kind() == StorageErrorKind::CommitStatusUnknown",
        "CheckedCommandStageError::InternalDefect(",
        "pub(super) struct CheckedStagedCommand",
        "candidate: RetainedCheckedCommitCandidate",
        "expected_outcome: StoredOutcomeV1",
        "pub(super) enum CheckedCommandCommitResult",
        "StatusUnknown(Box<UncertainCommandCommit>)",
        "pub(super) struct UncertainCommandCommit",
        "lookup_candidates: IdempotencyLookupCandidatesV1",
        "pub(super) fn commit(\n        self,",
        "pub(super) fn commit_group(",
        ".commit_with_service_audit_transitions(durability_mode, audits)",
        "None => staged.commit(durability_mode)",
        "finish_checked_commit(",
        "batch.outcomes() == std::slice::from_ref(&expected_outcome)",
        "CheckedCommandCommitResult::StatusUnknown(Box::new(UncertainCommandCommit",
        "pub(super) fn resolve_uncertain_command_commit(",
        "repository.lookup_admission(uncertain.lookup_candidates.clone())",
        "ProvenNotCommitted(ProvenNonCommitCommand)",
        "uncertain: Box<UncertainCommandCommit>",
        "into_pending_after_proven_noncommit()",
        "if outcome == uncertain.expected_outcome",
        "StoredAdmissionStateV1::ExecutionFailed(failure)",
        "uncertain.candidate.matches_terminal_failure(&failure)",
        "fn finish_post_apply_group_commit(",
        "candidate: UncertainCommandCandidate::PostApply(entry.candidate)",
    ] {
        assert!(
            production.contains(required),
            "missing checked record-chain mechanism {required}"
        );
    }
    let builder = production
        .split_once("fn build_atomic_command_record_set(")
        .and_then(|(_, rest)| {
            rest.split_once("\npub(super) fn prepare_sequence_free_capsule(")
                .map(|(body, _)| body)
        })
        .expect("private record graph builder");
    assert!(!builder.starts_with("\n    assignment:"));
    assert!(!builder.contains("events.clone()"));
    assert!(!builder.contains("StoredOutboxIntentV1::new"));
    assert!(!builder.starts_with("\n    write_plan:"));
    assert!(!production.contains("pub(crate) fn build_atomic_command_record_set"));
    assert!(!production.contains("pub(super) fn build_atomic_command_record_set"));
    assert!(!production.contains("ProvenanceIdSource"));
    assert_eq!(
        production
            .matches("CheckedCommandCommitResult::StatusUnknown(Box::new(")
            .count(),
        1,
        "only engine commit may construct uncertain command state"
    );
    let stage_transition = production
        .split_once("let (staged, candidate) = match candidate.stage(records)")
        .and_then(|(_, rest)| rest.split_once("\n    Ok((").map(|(body, _)| body))
        .expect("checked stage transition");
    assert!(stage_transition.contains("StorageErrorKind::CommitStatusUnknown"));
    assert!(stage_transition.contains("CheckedCommandStageError::InternalDefect"));
    assert!(!stage_transition.contains("CheckedCommandCommitResult::StatusUnknown"));
    let transition = production
        .split_once("pub(super) fn build_and_stage_checked_candidate")
        .and_then(|(_, rest)| {
            rest.split_once("\n/// Derives the complete successful-command graph")
                .map(|(body, _)| body)
        })
        .expect("checked build-and-stage transition");
    assert_eq!(transition.matches("candidate.stage(records)").count(), 1);
    assert!(!transition.contains("assigned:"));
    assert!(!transition.contains("assigned.stage("));
}

#[test]
fn manifest_has_only_the_reviewed_dependencies_needed_by_commit_orchestration() {
    let production = manifest_section("[dependencies]\n");
    assert_eq!(
        riffdb_dependencies(production),
        vec![
            "riffdb-observability",
            "riffdb-catalog",
            "riffdb-conflict",
            "riffdb-contract-ir",
            "riffdb-idempotency",
            "riffdb-invariant",
            "riffdb-policy",
            "riffdb-projection",
            "riffdb-runtime",
            "riffdb-storage-api",
            "riffdb-types",
        ]
    );
    assert_eq!(
        riffdb_dependencies(manifest_section("[dev-dependencies]\n")),
        vec![
            "riffdb-auth",
            "riffdb-contract-compiler",
            "riffdb-policy",
            "riffdb-storage-redb",
            "riffdb-testkit",
        ]
    );

    for forbidden in [
        "riffdb-service",
        "riffdb-proto",
        "riffdb-api-grpc",
        "riffdb-api-mcp",
        "riffdb-storage-redb",
        "riffdb-auth",
        "riffdb-contract-compiler",
        "riffdb-contract-syntax",
        "riffdb-testkit",
        "tonic",
        "rmcp",
        "redb",
        "getrandom",
        "rand",
        "uuid",
    ] {
        assert!(
            !production.contains(forbidden),
            "commit production manifest contains forbidden dependency {forbidden}"
        );
    }

    assert_eq!(
        production.lines().find(|line| line.starts_with("tokio =")),
        Some(
            "tokio = { version = \"=1.54.1\", default-features = false, features = [\"rt\", \"sync\", \"time\", \"macros\"] }"
        ),
        "Tokio must retain the exact reviewed current-thread channel and select! feature graph"
    );
}

#[test]
fn command_preparation_is_a_move_only_exact_join_without_ambient_authority() {
    let production_source = COMMAND_PREPARATION_SOURCE
        .split_once("#[cfg(test)]")
        .map_or(COMMAND_PREPARATION_SOURCE, |(production, _)| production);
    for required in [
        "pub struct CommandCancellationHandle",
        "pub fn cancel(&self)",
        "pub struct CommandRequestControl",
        "deadline: Instant",
        "cancellation: CancellationToken",
        "pub fn new(deadline: Instant) -> (Self, CommandCancellationHandle)",
        "let cancellation = CancellationToken::new()",
        "pub struct CommandExecutionPreparation",
        "let Some(idempotency_field) = plan.idempotency_input()",
        "idempotency.matches_preparation(reference, &normalized_input, idempotency_field)",
        "input_facts.matches_command(plan, &normalized_input)",
        "authorization.lineage() != reference.contract_lineage()",
        "authorization.version() != reference.contract_version()",
        "authorization.command_id() != reference.command_id()",
        "authorization.database_id() != database_id",
        "authorization.environment() != environment",
        "plan.execution_class() != ExecutionClass::IdempotentMutation",
        "authorization.class() != CommandExecutionClass::Mutation",
        "authorization.partition().lineage() != reference.contract_lineage()",
        "authorization.partition().partition_key() != input_facts.partition_key()",
        "idempotency.matches_scope(",
        "authorization.actor().tenant_scope()",
        "authorization.actor().principal_id()",
        "pub(crate) fn into_parts(self) -> CommandExecutionPreparationParts",
        "pub struct CommandExecutionPreparationError",
        "_private: ()",
    ] {
        assert!(
            production_source.contains(required),
            "command preparation is missing reviewed mechanism {required}"
        );
    }

    for forbidden in [
        "Instant::now",
        "SystemTime",
        ".is_cancelled()",
        "Serialize",
        "Deserialize",
        "prost::",
        "StorageEngine",
        "AdmissionRepository",
        "CommitIntent",
        "pub fn deadline(",
        "pub fn cancellation(",
        "pub fn request_id(",
        "pub fn resolved_plan(",
        "pub fn normalized_input(",
        "pub enum CommandExecutionPreparationError",
        "IdempotencyBindingMismatch",
        "IdempotencyScopeMismatch",
        "InputFactsBindingMismatch",
        "AuthorizationBindingMismatch",
        "ExecutionClassMismatch",
        "PartitionBindingMismatch",
        "pub fn new(deadline: Instant, cancellation:",
    ] {
        assert!(
            !production_source.contains(forbidden),
            "command preparation crosses reviewed boundary through {forbidden}"
        );
    }

    let control = production_source
        .split_once("pub struct CommandRequestControl {")
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("request-control body");
    let preparation = production_source
        .split_once("pub struct CommandExecutionPreparation {")
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("preparation body");
    let cancellation_handle = production_source
        .split_once("pub struct CommandCancellationHandle {")
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("cancellation-handle body");
    assert!(
        !cancellation_handle.contains("pub "),
        "cancellation-handle fields must remain private"
    );
    assert!(
        !control.contains("pub "),
        "request-control fields must remain private"
    );
    assert!(
        !preparation.contains("pub "),
        "preparation retained fields must remain private"
    );
    assert!(
        !LIB_SOURCE.contains("CancellationToken"),
        "commit must not re-export the conflict-manager cancellation type"
    );
}

#[test]
fn command_admission_is_private_move_only_and_orders_external_calls_exactly() {
    let production_source = COMMAND_ADMISSION_SOURCE
        .split_once("#[cfg(test)]")
        .map_or(COMMAND_ADMISSION_SOURCE, |(production, _)| production);
    for required in [
        "pub(crate) enum CommandAdmissionResult",
        "Execute(Box<CommandExecutionCandidate>)",
        "Outcome(StoredOutcomeV1)",
        "ExecutionFailed(StoredExecutionFailedV1)",
        "pub(crate) enum CommandAdmissionError",
        "Recheck(IdempotencyRecheckError)",
        "AdmissionWrite(StorageError)",
        "struct CommandSnapshotRequestProof",
        "pub(crate) struct CommandExecutionCandidate",
        "resolved_plan: ResolvedExecutablePlan",
        "normalized_input: CanonicalRecord",
        "commit_context: PreEvaluationCommitContext",
        "raw_conflict_keys: Vec<ConflictKey>",
        "invocation_request_id: RequestId",
        "deadline: Instant",
        "cancellation: CancellationToken",
        "pub(crate) fn reduce_command_admission(",
        "IdempotencyRecheckExecutor::new(repository)",
        ".recheck(idempotency)",
        "lower_provenance_claims(&parts.authorization)",
        "StoredPendingAdmissionV1::new_with_causation(",
        "AdmissionRequestV1::new(lookup_candidates.clone(), &context)",
        "candidate(lowered, context, true, lookup_candidates)",
        "raw.sort_unstable()",
        "raw.dedup()",
        "raw.is_empty() || raw.len() > MAX_COMMAND_CONFLICT_KEYS_V1",
        "hashes.sort_unstable()",
        "hashes.windows(2).any(|pair| pair[0] == pair[1])",
        "SnapshotRequest::new_with_cascade(",
        "Vec::new()",
    ] {
        assert!(
            production_source.contains(required),
            "command admission is missing reviewed mechanism {required}"
        );
    }

    assert!(LIB_SOURCE.contains("mod command_admission;"));
    assert!(!LIB_SOURCE.contains("pub mod command_admission"));
    assert!(!LIB_SOURCE.contains("pub use command_admission"));
    assert_eq!(production_source.matches(".recheck(").count(), 1);
    assert_eq!(production_source.matches(".admit_or_resolve(").count(), 0);
    assert_eq!(
        production_source
            .matches(".admit_or_resolve_group(")
            .count(),
        0
    );

    let candidate_body = production_source
        .split_once("pub(crate) struct CommandExecutionCandidate {")
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("execution-candidate body");
    let snapshot_proof_body = production_source
        .split_once("struct CommandSnapshotRequestProof {")
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("snapshot-proof body");
    assert!(!candidate_body.contains("pub "));
    assert!(!snapshot_proof_body.contains("pub "));
    for forbidden in [
        "#[derive(Clone",
        "#[derive(Copy",
        "impl Clone for CommandExecutionCandidate",
        "impl Clone for CommandSnapshotRequestProof",
        "Serialize",
        "Deserialize",
        "prost::",
        "StorageEngine",
        "StorageWrite",
        "riffdb_runtime",
        "riffdb_contract_compiler",
        "SystemTime",
        "Instant::now",
        "async fn",
        ".await",
    ] {
        assert!(
            !production_source.contains(forbidden),
            "command admission crosses reviewed boundary through {forbidden}"
        );
    }

    let vacant_body = production_source
        .split_once("fn prepare_vacant(")
        .and_then(|(_, remainder)| remainder.split_once("\n}\n"))
        .map(|(body, _)| body)
        .expect("bounded vacant-admission implementation");
    let lowering = vacant_body
        .find("lower_preparation(parts, normalized_input, conflict_hasher)")
        .expect("pure lowering");
    let clock = vacant_body.find("clock.now()").expect("one clock sample");
    let request = vacant_body
        .find("AdmissionRequestV1::new")
        .expect("one prepared admission request");
    assert!(
        lowering < clock,
        "pure lowering must finish before clock sampling"
    );
    assert!(
        clock < request,
        "clock sampling must precede admission request construction"
    );
    assert!(
        !production_source.contains("repository.admit_or_resolve_group(requests)"),
        "fresh terminal admission must not persist Pending state"
    );
}

#[test]
fn command_attempt_owns_sealed_authority_around_synchronous_recheck_snapshot_and_runtime() {
    let production_source = COMMAND_ATTEMPT_SOURCE
        .split_once("#[cfg(test)]")
        .map_or(COMMAND_ATTEMPT_SOURCE, |(production, _)| production);
    for required in [
        "pub(crate) const MAX_COMMAND_EVALUATION_ATTEMPTS_V1: usize = 3",
        "pub(crate) struct PendingCommandAttempts",
        "commit_context: PreEvaluationCommitContext",
        "lookup_candidates: IdempotencyLookupCandidatesV1",
        "completed_attempts: usize",
        "pub(crate) enum CommandAttemptResolution",
        "Evaluated(EvaluatedCommandAttempt)",
        "ExecutionFault(ExecutionFaultAttempt)",
        "OutcomeReplay(StoredOutcomeV1)",
        "ExecutionFailureReplay(StoredExecutionFailedV1)",
        "lease: MutationLease",
        "snapshot: MaterializedCommandSnapshot",
        "pub(crate) enum ResourceLimitFaultEvidence",
        "Runtime(MaterializedCommandSnapshot)",
        "Materialization(CommandSnapshotResourceLimitEvidence)",
        "pub(crate) enum ExecutionFaultAttempt",
        "Arithmetic {",
        "ResourceLimit {",
        "fn has_exact_semantic_join(&self) -> bool",
        "pub(crate) async fn evaluate_next_command_attempt(",
        "pub(crate) async fn acquire_command_attempt(",
        "pub(crate) async fn acquire_commutative_command_group(",
        "pub(crate) enum CommandMutationAuthority",
        "ProvenCommutativeGroup",
        "state.commutative_child_append_proof().is_none()",
        "pub(crate) fn evaluate_acquired_command_attempt(",
        ".acquire_mut(",
        ".lookup_admission(acquired.lookup_candidates().clone())",
        "read_published(&mut state, snapshots, request, None)?",
        "if !snapshot_matches_request(&state.snapshot_request, &raw_snapshot)",
        ".materialize_command_snapshot_for_input(",
        "state.completed_attempts >= MAX_COMMAND_EVALUATION_ATTEMPTS_V1",
        "state.completed_attempts = state",
        "let execution = catch_unwind(AssertUnwindSafe(|| {",
        "execute_command(",
        ".map_err(|_| CommandAttemptError::EvaluationPanicked)?",
        "snapshot.resolved_plan().bundle().bundle()",
        "snapshot.snapshot()",
        "pending.admission_request_id()",
        "pending.actor().clone()",
        "pending.logical_time()",
        "pending.partition_key().clone()",
        "if !state.terminal_admission && pending == *state.commit_context.pending()",
        "outcome_matches_state(&outcome, &state)",
        "failure_matches_state(&failure, &state)",
        "Ok(ExecutionResult::ReadOnly(_)) | Err(ExecutionFault::Integrity)",
    ] {
        assert!(
            production_source.contains(required),
            "command attempt is missing reviewed mechanism {required}"
        );
    }

    assert!(LIB_SOURCE.contains("mod command_attempt;"));
    assert!(!LIB_SOURCE.contains("pub mod command_attempt"));
    assert!(!LIB_SOURCE.contains("pub use command_attempt"));
    assert!(!production_source.contains("pub(super) fn into_parts("));
    assert!(!production_source.contains("code: ExecutionFailureCode"));
    let acquisition = production_source
        .split_once("pub(crate) async fn acquire_command_attempt(")
        .and_then(|(_, remainder)| {
            remainder.split_once("\n/// Rechecks, snapshots, and deterministically evaluates")
        })
        .map(|(body, _)| body)
        .expect("bounded acquisition phase");
    assert_eq!(acquisition.matches(".await").count(), 1);
    let after_acquisition = acquisition
        .split_once(".await")
        .map(|(_, tail)| tail)
        .expect("one acquisition await");
    assert!(
        !after_acquisition.contains(".await"),
        "no await is permitted while a mutation lease may be owned"
    );
    let evaluation = production_source
        .split_once("pub(crate) fn evaluate_acquired_command_attempt(")
        .and_then(|(_, remainder)| remainder.split_once("\n/// Acquires one canonical capability"))
        .map(|(body, _)| body)
        .expect("synchronous worker evaluation phase");
    assert!(!evaluation.contains(".await"));

    let context = production_source
        .split_once("fn transaction_context(")
        .and_then(|(_, remainder)| remainder.split_once("\nfn snapshot_matches_request("))
        .map(|(body, _)| body)
        .expect("bounded transaction-context lowering");
    assert!(
        !context.contains("invocation_request_id"),
        "runtime context must use the original admitted request identity"
    );

    let target_check = production_source
        .find("if !snapshot_matches_request(&state.snapshot_request, &raw_snapshot)")
        .expect("exact adapter target check");
    let materialization = production_source
        .find(".materialize_command_snapshot_for_input(&state.normalized_input, raw_snapshot)")
        .expect("catalog materialization");
    // ADR-0424: the read view decided the hidden rows; the attempt consumes
    // those decisions after its slot and before the snapshot is materialized.
    let observation = production_source
        .find("    observation_authority(&mut state)?;")
        .expect("observation authority before materialization");
    assert!(observation < materialization);
    let attempt_counter = production_source
        .find("state.completed_attempts = state")
        .expect("accepted attempt-slot consumption");
    let runtime = production_source
        .find("let execution = catch_unwind(AssertUnwindSafe(|| {")
        .expect("deterministic runtime call");
    assert!(target_check < attempt_counter);
    assert!(attempt_counter < materialization);
    assert!(materialization < runtime);

    let lookup_evaluation = production_source
        .split_once("pub(crate) fn evaluate_acquired_command_attempt(")
        .and_then(|(_, remainder)| {
            remainder.split_once("\n/// Finishes one acquired attempt after")
        })
        .map(|(body, _)| body)
        .expect("single-attempt lookup evaluation");
    let lookup = lookup_evaluation
        .find(".lookup_admission(acquired.lookup_candidates().clone())")
        .expect("exact acquired-attempt lookup");
    let lower = lookup_evaluation
        .find("evaluate_acquired_command_attempt_after_lookup(acquired, durable, snapshots)")
        .expect("checked lookup lowering");
    assert!(lookup < lower);

    let checked_evaluation = production_source
        .split_once("pub(crate) fn evaluate_acquired_command_attempt_after_lookup(")
        .and_then(|(_, remainder)| {
            remainder.split_once("\n/// Finishes one acquired attempt from a snapshot")
        })
        .map(|(body, _)| body)
        .expect("checked lookup evaluation");
    let lower = checked_evaluation
        .find("lower_acquired_admission(acquired, durable)?")
        .expect("checked admission lowering");
    let post_lookup_control = checked_evaluation
        .find("check_request_control(state.deadline, &state.cancellation)?;")
        .expect("post-Pending control point");
    let snapshot_read = checked_evaluation
        .find("read_published(&mut state, snapshots, request, None)?")
        .expect("snapshot read");
    assert!(lower < post_lookup_control);
    assert!(post_lookup_control < snapshot_read);

    let admission_lowering = function_body(production_source, "fn lower_acquired_admission(");
    assert!(admission_lowering.contains("CommandAttemptResolution::OutcomeReplay(outcome)"));
    assert!(
        admission_lowering.contains("CommandAttemptResolution::ExecutionFailureReplay(failure)")
    );

    for forbidden in [
        "pub mod command_attempt",
        "pub use command_attempt",
        "StorageEngine",
        "StorageWrite",
        "ProvenanceIdSource",
        "riffdb_contract_compiler",
        "SystemTime",
        "tokio::",
        "spawn(",
        "sleep(",
        "std::net",
        "std::fs",
        "begin_command",
        "assign_sequence",
    ] {
        assert!(
            !production_source.contains(forbidden),
            "command attempt crosses reviewed boundary through {forbidden}"
        );
    }
}

#[test]
fn command_driver_public_surface_is_closed_and_has_no_storage_or_transport_authority() {
    let production = production_source(COMMAND_EXECUTION_SOURCE);
    assert_eq!(
        top_level_enum_variant_names(production, "pub enum CommandExecutionResult {"),
        [
            "Committed",
            "ExecutionFailed",
            "PreparationChanged",
            "InputMismatch",
            // ADR-0429 decisions 3 and 4: same-principal sibling lineages.
            "KeyHeldByAnotherCapability",
        ]
    );
    assert_eq!(
        top_level_enum_variant_names(production, "pub enum CommandExecutionErrorKind {"),
        [
            "AuthorizationDenied",
            "Cancelled",
            "DeadlineExceeded",
            "RetryBudgetExhausted",
            "CommitCheckRejected",
            "DuplicateTarget",
            "RequestConflict",
            // ADR-0378 decision 3: non-terminal refusal of one saga step.
            "SagaStepSuperseded",
            "ResourceLimit",
            // ADR-0427 decision 7: service releases ResourceLimit naming the
            // fixed allowance, with no storage detail or mutable bound.
            "HiddenWorkCeiling",
            "ContractMismatch",
            "StorageUnavailable",
            // ADR-0420 decision 8: a typed storage capacity refusal.
            "StorageCapacity",
            "OutcomeUnknown",
            // ADR-0428 decision 5: request-scoped defects keep the coordinator
            // live; only typed authoritative storage corruption stops it.
            "RequestDefect",
            "StorageCorruption",
            "InternalDefect",
            "CoordinatorStopped",
            "CoordinatorFenced",
        ]
    );

    let result = braced_item_body(production, "pub enum CommandExecutionResult {");
    assert!(result.contains("Committed(CommittedOutcome)"));
    assert!(result.contains("ExecutionFailed(ExecutionFailedOutcome)"));
    let error_kind = braced_item_body(production, "pub enum CommandExecutionErrorKind {");
    let error = braced_item_body(production, "pub struct CommandExecutionError {");
    assert!(
        !error
            .lines()
            .any(|line| line.trim_start().starts_with("pub ")),
        "executor error detail must remain private"
    );
    let error_impl = braced_item_body(production, "impl CommandExecutionError {");
    let public_error_methods = error_impl
        .lines()
        .map(str::trim_start)
        .filter(|line| line.starts_with("pub "))
        .collect::<Vec<_>>();
    assert_eq!(
        public_error_methods,
        ["pub const fn kind(&self) -> CommandExecutionErrorKind {"]
    );

    let public_surface = [result, error_kind, error, public_error_methods[0]].join("\n");
    for forbidden in [
        "StoredExecutionFailedV1",
        "StoredOutcomeV1",
        "StorageError",
        "StorageErrorKind",
        "AdmissionRepository",
        "SnapshotReader",
        "ApplicationCommandTransactionPort",
        "ExecutionFailureTransitionPort",
        "StorageEngine",
        "StorageWrite",
        "tonic::",
        "rmcp::",
        "prost::",
        "redb::",
    ] {
        assert!(
            !public_surface.contains(forbidden),
            "public command result/error surface exposes forbidden authority {forbidden}"
        );
    }

    assert_eq!(
        top_level_enum_variant_names(production, "pub enum CoordinatorDurability {"),
        ["Sync", "Group"]
    );
    let durability = braced_item_body(production, "pub enum CoordinatorDurability {");
    let durability_impl = braced_item_body(production, "impl CoordinatorDurability {");
    let durability_derive = production
        .split_once("pub enum CoordinatorDurability {")
        .expect("coordinator durability declaration")
        .0
        .rsplit_once("#[derive(")
        .expect("coordinator durability derive")
        .1;
    assert!(!durability.contains("Memory"));
    assert!(!durability_impl.contains("DurabilityMode::Memory"));
    assert!(!durability_derive.contains("Default"));
    assert!(!production.contains("impl Default for CoordinatorDurability"));
}

#[test]
fn completion_owner_can_publish_but_carries_no_storage_or_sequence_authority() {
    let production = production_source(AUDIT_EXECUTOR_SOURCE);
    let owner = braced_item_body(production, "struct CompletionOwner {");
    assert!(owner.contains("notifications: Arc<dyn ApplicationCommitNotificationSink>"));
    assert!(owner.contains("telemetry: Arc<dyn CommitTelemetry>"));
    assert!(owner.contains("lifecycle: ActorLifecyclePublisher"));
    for forbidden in [
        "operations",
        "CoordinatorActorOperations",
        "Repository",
        "Storage",
        "assign_sequence",
        "drive_command",
        "append_audit",
    ] {
        assert!(
            !owner.contains(forbidden),
            "completion owner gained forbidden authority through {forbidden}"
        );
    }
    assert!(production.contains("struct InFlightWriterUnit"));
    assert!(production.contains("struct SubmittedCompletionUnit"));
    assert!(production.contains("unit: SubmittedWriterUnit"));
    assert!(production.contains("sync_channel::<SubmittedCompletionUnit>"));
}

#[test]
fn command_driver_fences_uncertain_admission_before_one_nonexecuting_recovery_read() {
    let production = production_source(COMMAND_EXECUTION_SOURCE);
    let driver = production
        .split_once("pub(super) async fn drive_command_execution<P>(")
        .and_then(|(_, remainder)| {
            remainder.split_once("\nasync fn drive_pending_command_attempts<P>(")
        })
        .map(|(body, _)| body)
        .expect("top-level command driver");

    for required_arm in [
        "Ok(CommandAdmissionResult::Execute(candidate))",
        "Ok(CommandAdmissionResult::Outcome(outcome))",
        "Ok(CommandAdmissionResult::ExecutionFailed(failure))",
        "Ok(CommandAdmissionResult::PreparationChanged)",
        "Ok(CommandAdmissionResult::InputMismatch)",
        "Err(CommandAdmissionError::AdmissionStatusUnknown(uncertain))",
        "Err(CommandAdmissionError::Recheck(IdempotencyRecheckError::Storage(error)))",
        "Err(CommandAdmissionError::AdmissionWrite(error))",
        "Err(CommandAdmissionError::Clock(error))",
        "Err(CommandAdmissionError::Recheck(IdempotencyRecheckError::Integrity(_)))",
        "Err(CommandAdmissionError::Integrity)",
    ] {
        assert!(
            driver.contains(required_arm),
            "top-level command admission is missing exhaustive arm {required_arm}"
        );
    }
    assert_eq!(driver.matches("reduce_command_admission(").count(), 1);

    let uncertain = driver
        .split_once("Err(CommandAdmissionError::AdmissionStatusUnknown(uncertain)) => {")
        .and_then(|(_, remainder)| {
            remainder.split_once(
                "\n        Err(CommandAdmissionError::Recheck(IdempotencyRecheckError::Storage(error)))",
            )
        })
        .map(|(body, _)| body)
        .expect("uncertain admission branch");
    let fence = uncertain
        .find("lifecycle.fence(")
        .expect("uncertain admission fence publication");
    let resolution = uncertain
        .find("resolve_uncertain_command_admission(port, *uncertain)")
        .expect("same-key uncertain admission read");
    assert!(fence < resolution);
    assert_eq!(
        uncertain
            .matches("resolve_uncertain_command_admission(port, *uncertain)")
            .count(),
        1
    );
    for resolution_arm in [
        "UncertainCommandAdmissionResolution::ProvenPending(candidate)",
        "UncertainCommandAdmissionResolution::Outcome(outcome)",
        "UncertainCommandAdmissionResolution::ExecutionFailed(failure)",
        "UncertainCommandAdmissionResolution::OutcomeUnknown(failure)",
        "UncertainCommandAdmissionResolution::Integrity",
    ] {
        assert!(
            uncertain.contains(resolution_arm),
            "uncertain admission is missing exhaustive resolution {resolution_arm}"
        );
    }
    assert!(!uncertain.contains("_ =>"));

    let proven_pending = uncertain
        .split_once("UncertainCommandAdmissionResolution::ProvenPending(candidate) => {")
        .and_then(|(_, remainder)| {
            remainder.split_once(
                "\n                UncertainCommandAdmissionResolution::Outcome(outcome)",
            )
        })
        .map(|(body, _)| body)
        .expect("proven pending resolution");
    assert!(proven_pending.contains("drop(candidate)"));
    // Proven not written: retryable StorageUnavailable, or the typed capacity
    // refusal the storage error carries (`ADR-0420` decision 8).
    assert!(proven_pending.contains("proven_not_written_kind(&"));
    let not_written = production
        .split_once(
            "fn proven_not_written_kind(write: &StorageError) -> CommandExecutionErrorKind {",
        )
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("proven-not-written classification");
    assert!(not_written.contains(".capacity_refusal()"));
    assert!(
        not_written.contains(".map_or(CommandExecutionErrorKind::StorageUnavailable, |reason| {")
    );
    assert!(not_written.contains("CommandExecutionErrorKind::StorageCapacity(reason)"));
    for forbidden in [
        "evaluate_next_command_attempt",
        "PendingCommandAttempts::from_admission",
        "drive_pending_command_attempts",
        "continue_evaluated_command",
        "next_provenance_id",
        "bind_provenance",
    ] {
        assert!(
            !proven_pending.contains(forbidden),
            "fenced ProvenPending admission must not resume through {forbidden}"
        );
    }
}

#[test]
fn command_driver_fences_every_late_unknown_and_owns_one_bounded_retry_loop() {
    let production = production_source(COMMAND_EXECUTION_SOURCE);
    let evaluated = production
        .split_once("pub(super) fn continue_evaluated_command<P>(")
        .and_then(|(_, remainder)| {
            remainder
                .split_once("\n/// Revalidates and terminalizes one deterministic execution fault.")
        })
        .map(|(body, _)| body)
        .expect("evaluated-command continuation");
    let capacity_refusal =
        "resolve_checked_reserve_decision(indexed.reserve_capacity(), lifecycle)";
    assert!(evaluated.contains(capacity_refusal));
    assert!(
        evaluated
            .find(capacity_refusal)
            .expect("aggregate capacity refusal")
            < evaluated
                .find("let assigned = match reserved.assign_sequence()")
                .expect("sequence assignment")
    );
    let reserve_resolution = production
        .split_once("fn resolve_checked_reserve_decision<P, C>(")
        .and_then(|(_, remainder)| {
            remainder
                .split_once("\n/// Revalidates and terminalizes one deterministic execution fault.")
        })
        .map(|(body, _)| body)
        .expect("checked reserve-decision resolution");
    assert!(reserve_resolution.contains(
        "CheckedReserveDecision::OwnWriteSetExceedsCap => Err(own_write_set_exceeds_cap())"
    ));
    assert!(
        reserve_resolution
            .contains("CheckedReserveDecision::BatchFull { .. } => Err(capacity_unavailable())")
    );
    assert!(
        reserve_resolution
            .contains("| CheckedReserveDecision::Integrity => Err(internal_defect(lifecycle))")
    );
    let capacity_helper = production
        .split_once("fn capacity_unavailable() -> CommandDriverContinuation {")
        .and_then(|(_, remainder)| remainder.split_once("\nfn proven_storage_failure("))
        .map(|(body, _)| body)
        .expect("aggregate capacity helper");
    assert!(capacity_helper.contains("CommandExecutionErrorKind::StorageUnavailable"));
    for forbidden in [
        "lifecycle.stop()",
        "lifecycle.fence(",
        "internal_defect",
        "StorageError",
    ] {
        assert!(
            !capacity_helper.contains(forbidden),
            "aggregate capacity refusal must not cross {forbidden}"
        );
    }
    let uncertain_commit = evaluated
        .split_once("CheckedCommandCommitResult::StatusUnknown(uncertain) => {")
        .and_then(|(_, remainder)| {
            remainder.split_once("\n        CheckedCommandCommitResult::Integrity")
        })
        .map(|(body, _)| body)
        .expect("uncertain successful-command commit");
    assert_eq!(
        uncertain_commit
            .matches("resolve_uncertain_command_commit(port, uncertain)")
            .count(),
        1
    );
    assert!(
        uncertain_commit
            .find("lifecycle.fence(")
            .expect("successful-command fence publication")
            < uncertain_commit
                .find("resolve_uncertain_command_commit(port, uncertain)")
                .expect("successful-command same-key read")
    );

    let execution_fault = production
        .split_once("pub(super) fn continue_execution_fault<P>(")
        .and_then(|(_, remainder)| remainder.split_once("\nfn after_rollback<P>("))
        .map(|(body, _)| body)
        .expect("execution-fault continuation");
    let uncertain_failure = execution_fault
        .split_once("ExecutionFailureTerminalizeResult::StatusUnknown(uncertain) => {")
        .and_then(|(_, remainder)| {
            remainder.split_once("\n        ExecutionFailureTerminalizeResult::Integrity")
        })
        .map(|(body, _)| body)
        .expect("uncertain execution-failure terminalization");
    assert_eq!(
        uncertain_failure
            .matches("resolve_uncertain_execution_failure(port, uncertain)")
            .count(),
        1
    );
    assert!(
        uncertain_failure
            .find("lifecycle.fence(")
            .expect("execution-failure fence publication")
            < uncertain_failure
                .find("resolve_uncertain_execution_failure(port, uncertain)")
                .expect("execution-failure same-key read")
    );
    assert_eq!(
        production
            .matches("::StatusUnknown(uncertain) => {")
            .count(),
        4,
        "single, compatible-group, serial-group, and execution-failure transitions may become status-unknown"
    );

    let attempt_driver = production
        .split_once("async fn drive_pending_command_attempts<P>(")
        .and_then(|(_, remainder)| remainder.split_once("\nfn terminal_continuation("))
        .map(|(body, _)| body)
        .expect("bounded attempt driver");
    assert_eq!(attempt_driver.matches("loop {").count(), 1);
    assert_eq!(
        attempt_driver
            .matches("evaluate_next_command_attempt(")
            .count(),
        1
    );
    assert_eq!(
        attempt_driver
            .matches("continue_evaluated_command(")
            .count(),
        1
    );
    let resolution_helper = production
        .split_once("fn continuation_from_attempt_resolution<P>(")
        .and_then(|(_, remainder)| remainder.split_once("\nasync fn drive_pending_items<P>("))
        .map(|(body, _)| body)
        .expect("attempt-resolution helper");
    assert_eq!(
        attempt_driver
            .matches("continuation_from_attempt_resolution(")
            .count(),
        1
    );
    assert_eq!(
        resolution_helper
            .matches("continue_execution_fault(")
            .count(),
        1
    );
    assert!(attempt_driver.contains("CommandDriverContinuation::Retry(retry) => state = *retry"));
    assert_eq!(attempt_driver.matches(".await").count(), 1);

    let attempt_source = production_source(COMMAND_ATTEMPT_SOURCE);
    assert!(attempt_source.contains("MAX_COMMAND_EVALUATION_ATTEMPTS_V1: usize = 3"));
    assert!(
        attempt_source.contains("state.completed_attempts >= MAX_COMMAND_EVALUATION_ATTEMPTS_V1")
    );
}

#[test]
fn command_driver_maps_caught_runtime_panics_to_the_public_internal_defect() {
    let attempt_source = production_source(COMMAND_ATTEMPT_SOURCE);
    assert!(attempt_source.contains("let execution = catch_unwind(AssertUnwindSafe(|| {"));
    assert!(attempt_source.contains(".map_err(|_| CommandAttemptError::EvaluationPanicked)?"));
    assert!(!attempt_source.contains("resume_unwind"));

    let production = production_source(COMMAND_EXECUTION_SOURCE);
    let mapping = production
        .split_once("pub(super) fn command_attempt_failure(")
        .and_then(|(_, remainder)| remainder.split_once("\nfn storage_error("))
        .map(|(body, _)| body)
        .expect("command-attempt public error mapping");
    assert_eq!(
        mapping
            .matches("CommandAttemptError::EvaluationPanicked")
            .count(),
        1
    );
    let panic_arm = mapping
        .split_once("CommandAttemptError::EvaluationPanicked => {")
        .and_then(|(_, remainder)| {
            remainder.split_once("\n        CommandAttemptError::PendingRecheck(error)")
        })
        .map(|(body, _)| body)
        .expect("caught-runtime-panic mapping");
    assert!(panic_arm.contains("CommandExecutionErrorKind::InternalDefect"));
    for forbidden in [
        "panic!",
        "resume_unwind",
        "StorageError",
        "StoredExecutionFailedV1",
    ] {
        assert!(
            !panic_arm.contains(forbidden),
            "caught runtime panic leaks or resumes through {forbidden}"
        );
    }
}

#[test]
fn reviewed_tokio_owner_and_lock_graph_are_frozen() {
    assert_eq!(
        production_dependency_owners("tokio"),
        [
            "riffdb-api-grpc",
            "riffdb-api-mcp",
            "riffdb-cli",
            // ADR-0454 Node.js N-API extension: bridges JS Promises onto the
            // same first-party Tokio runtime and driver pool as the Rust client.
            "riffdb-client-node-native",
            // Python extension: bridges Python awaitables onto the same
            // current first-party Tokio runtime as the Rust client.
            "riffdb-client-python-native",
            // Client: `time` only for non-blocking Overloaded backoff (already
            // transitive via tonic; see riffdb-client-rust Cargo.toml comment).
            "riffdb-client-rust",
            "riffdb-commit",
            // ADR-0106 driver host: owns the bounded local socket/session
            // runtime while all remote transport trust remains in the Rust
            // application client.
            "riffdb-driver-host",
            "riffdb-mcp-stdio",
            // ADR-0443 / WP-1053: Kubernetes operator reconciler built on
            // `kube` and Tokio.
            "riffdb-operator",
            // ADR-0387 decision 1: the control plane runs OpenRaft on its
            // `tokio-rt` runtime. The crate names `rt`, `sync` and `time`;
            // `openraft-rt-tokio` also enables `rt-multi-thread` on non-wasm
            // targets, which the server's runtime already unifies.
            "riffdb-replication",
            "riffdb-server",
            // WP-971 multi-node endurance harness (unpublished test support):
            // the exit-gate binary drives local fleets on `rt-multi-thread`,
            // `macros` and `time`, a subset the server already unifies.
            "riffdb-testkit-server",
        ],
        "a new production Tokio owner requires dependency and feature-unification review"
    );
    for exact_entry in [
        "name = \"tokio\"\nversion = \"1.54.1\"\nsource = \"registry+https://github.com/rust-lang/crates.io-index\"\nchecksum = \"b52fd3255258d26fac7264ab5a76b53c13367136dc011d3d6ad4f8ed070396a3\"\ndependencies = [\n \"bytes\",\n \"libc\",\n \"mio\",\n \"pin-project-lite\",\n \"signal-hook-registry\",\n \"socket2\",\n \"tokio-macros\",\n \"windows-sys 0.61.2\",\n]",
        "name = \"pin-project-lite\"\nversion = \"0.2.19\"\nsource = \"registry+https://github.com/rust-lang/crates.io-index\"\nchecksum = \"f120c8d5021b34abd2f2ffd7ee96687cbcd6c54a3e68d86b6169f4a5cd480ffe\"",
    ] {
        assert!(
            LOCKFILE.contains(exact_entry),
            "reviewed coordinator dependency lock entry changed: {exact_entry}"
        );
    }
}

#[test]
fn this_slice_has_no_concrete_clock_entropy_transport_or_engine_authority() {
    let sources = [
        LIB_SOURCE,
        AUDIT_SOURCE,
        CLOCK_SOURCE,
        INITIALIZATION_SOURCE,
        OUTCOME_SOURCE,
        PROVENANCE_SOURCE,
    ]
    .join("\n");

    for forbidden in [
        "std::time::",
        "SystemTime",
        "UNIX_EPOCH",
        "getrandom::",
        "rand::",
        "tokio::",
        "tonic::",
        "rmcp::",
        "redb::",
        "riffdb_service",
        "riffdb_proto",
        "riffdb_storage_redb",
    ] {
        assert!(
            !sources.contains(forbidden),
            "commit source contains forbidden authority {forbidden}"
        );
    }
}

#[test]
fn audit_view_is_borrowed_and_has_no_durable_or_policy_authority() {
    let production_source = AUDIT_SOURCE
        .split_once("#[cfg(test)]")
        .map_or(AUDIT_SOURCE, |(production, _)| production);

    assert!(production_source.contains("pub trait AdministrationAuditInputView: Send + Sync"));
    let trait_body = production_source
        .split_once("pub trait AdministrationAuditInputView: Send + Sync {")
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("audit view trait body");
    assert_eq!(
        trait_body.matches("    fn ").count(),
        12,
        "audit view must expose exactly the approved borrowed fields"
    );
    assert_eq!(
        production_source
            .matches("impl AdministrationAuditInputView for")
            .count(),
        0,
        "commit must not own the concrete service audit input"
    );
    for signature in [
        "fn request_id(&self) -> &RequestId",
        "fn operation(&self) -> &ServiceOperationV1",
        "fn phase(&self) -> &ServiceAuditPhaseV1",
        "fn principal_id(&self) -> &ActorId",
        "fn actor_kind(&self) -> &ActorKind",
        "fn capability_id(&self) -> &CapabilityId",
        "fn capability_revision(&self) -> &NonZeroU64",
        "fn ingress(&self) -> &ServiceIngressKindV1",
        "fn targets(&self) -> &ServiceAuditTargetsV1",
        "fn approval_id(&self) -> Option<&ApprovalId>",
        "fn link(&self) -> &ServiceAuditLinkV1",
        // ADR-0420 decision 8: the invocation's deadline, a copied value
        // that bounds the append's wait for storage capacity.
        "fn admission_deadline(&self) -> Option<&crate::AuditAdmissionDeadline>",
    ] {
        assert!(
            production_source.contains(signature),
            "audit view is missing borrowed field {signature}"
        );
    }

    for forbidden in [
        "fn administration_sequence(&self)",
        "fn audit_record_sequence(&self)",
        "fn assigned_sequence(&self)",
        "Timestamp",
        "ServiceAuditAppendIntentV1",
        "ServiceAuditAppendRepository",
        "append_service_audit",
        "StorageEngine",
        "StorageWrite",
        "PolicyDecision",
        "AuthorizationDecision",
        "RawCredential",
        "riffdb_service",
        "serde::",
        "prost::",
    ] {
        assert!(
            !production_source.contains(forbidden),
            "audit interface crosses forbidden authority through {forbidden}"
        );
    }
}

#[test]
fn coordinator_actor_uses_only_the_reviewed_current_thread_channel_surface() {
    let production_source = AUDIT_EXECUTOR_SOURCE
        .split_once("#[cfg(test)]\nmod tests {")
        .map_or(AUDIT_EXECUTOR_SOURCE, |(production, _)| production);

    for required in [
        "enum CoordinatorMessage",
        "mpsc::channel(channel_capacity)",
        ".try_reserve_owned()",
        ".reserve_owned()",
        "permit.send(CoordinatorMessage::AdministrationAudit",
        "permit.send(CoordinatorMessage::Shutdown)",
        "self.receiver.close()",
        "(!is_fenced(current)).then_some(fenced)",
        "use std::time::Instant;",
        "Instant::now()",
        "CommitGroupDispatchReason::QueueDrained",
        "receiver.recv().await",
    ] {
        assert!(
            production_source.contains(required),
            "coordinator actor is missing reviewed mechanism {required}"
        );
    }
    for shared_required in [
        "runtime::Builder::new_current_thread()",
        "thread::Builder::new()",
    ] {
        assert!(
            SHARED_POOL_SOURCE.contains(shared_required),
            "shared coordinator pool is missing reviewed mechanism {shared_required}"
        );
    }
    for forbidden in [
        "new_multi_thread",
        "tokio::spawn",
        "tokio::net",
        "tokio::fs",
        "tokio::signal",
        "SystemTime",
        "getrandom",
        "rand::",
        "redb::",
        // select! over the intake receiver + writer feedback is required by the
        // pipelined writer and the accepted completion-edge deadline.
        "join!",
        "spawn!",
        "std::sync::Mutex",
        "std::sync::RwLock",
        "ServiceAuditAppendRepository for",
    ] {
        assert!(
            !production_source.contains(forbidden),
            "coordinator actor crosses reviewed boundary through {forbidden}"
        );
    }
    assert!(
        production_source.contains("tokio::select!"),
        "pipelined intake must select over writer feedback and the admission receiver"
    );
    assert_eq!(
        production_source.matches(".append_service_audit(").count(),
        1,
        "the private synchronous audit driver must own the sole append call"
    );

    let shutdown_publication = production_source
        .split_once("fn initiate_shutdown_after_publication")
        .expect("shutdown publication implementation")
        .1
        .split_once("impl fmt::Debug for RunningCommandCoordinator")
        .expect("bounded shutdown publication implementation")
        .0;
    assert!(
        shutdown_publication
            .find(".compare_exchange(")
            .expect("draining-state publication")
            < shutdown_publication
                .find("submission_gate.close()")
                .expect("shutdown gate close")
    );
    let audit_execution = production_source
        .split_once("fn execute_audit(")
        .expect("audit execution implementation")
        .1
        .split_once("async fn execute_command")
        .expect("bounded audit execution implementation")
        .0;
    assert!(
        audit_execution.contains("StorageErrorKind::CommitStatusUnknown")
            && audit_execution.contains("self.lifecycle.fence(error.capacity_refusal());")
            && audit_execution.contains("Err(_) => self.lifecycle.stop()"),
        "audit execution must fence only unknown commit status and stop every proven failure"
    );
    let lifecycle_publication = production_source
        .split_once("impl CommandExecutionLifecycle for ActorLifecyclePublisher")
        .expect("actor lifecycle publication implementation")
        .1
        .split_once("struct CommandCoordinatorActor")
        .expect("bounded actor lifecycle publication implementation")
        .0;
    assert!(
        lifecycle_publication
            .find("(!is_fenced(current)).then_some(fenced)")
            .expect("fenced-state publication")
            < lifecycle_publication
                .find("submission_gate.close()")
                .expect("fenced gate close")
    );

    let drop_body = production_source
        .split_once("impl Drop for RunningCommandCoordinator {")
        .and_then(|(_, remainder)| remainder.split_once("\n}"))
        .map(|(body, _)| body)
        .expect("running coordinator Drop implementation");
    // Pipelined writer: Drop must join the intake actor so WriterHandle joins
    // the writer before returning (no orphaned write transaction).
    assert!(
        drop_body.contains(".join()"),
        "coordinator Drop must join the intake actor (and thus the writer)"
    );
}

#[test]
fn first_commit_notification_is_explicit_sequence_only_and_fail_closed() {
    for required in [
        "pub trait ApplicationCommitNotificationSink: Send + Sync",
        "sequence: CommitSequence",
        "Result<(), ApplicationCommitNotificationError>",
    ] {
        assert!(
            NOTIFICATION_SOURCE.contains(required),
            "notification boundary is missing {required}"
        );
    }
    for forbidden in [
        "StoredOutcomeV1",
        "CommitRecord",
        "EntityKey",
        "ActorId",
        "TenantScope",
        "Storage",
        "Repository",
        "riffdb_service",
        "serde::",
        "prost::",
    ] {
        assert!(
            !NOTIFICATION_SOURCE.contains(forbidden),
            "notification sink exposes forbidden authority {forbidden}"
        );
    }
    assert!(!NOTIFICATION_SOURCE.contains("impl Default"));

    let constructor = AUDIT_EXECUTOR_SOURCE
        .split_once("pub fn start<Repository>(")
        .and_then(|(_, remainder)| remainder.split_once(") -> Result<Self, CoordinatorStartError>"))
        .map(|(parameters, _)| parameters)
        .expect("production coordinator constructor");
    assert!(constructor.contains("notifications: Arc<dyn ApplicationCommitNotificationSink>"));

    let execution = AUDIT_EXECUTOR_SOURCE
        .split_once("async fn execute_command(")
        .and_then(|(_, remainder)| remainder.split_once("\n    fn execute_read_only("))
        .map(|(body, _)| body)
        .expect("bounded command completion path");
    for required in [
        "CommittedOutcomeDisposition::FirstCommit",
        "outcome.stored_outcome().commit_sequence()",
        "panic::catch_unwind",
        "self.notifications.publish_first_commit(sequence)",
        "self.lifecycle.stop()",
    ] {
        assert!(
            execution.contains(required),
            "first-commit publication is missing {required}"
        );
    }
    assert!(
        execution
            .find("drive_command(preparation).await")
            .expect("durable completion")
            < execution
                .find("publish_first_commit(sequence)")
                .expect("publication")
    );
    assert!(
        execution
            .find("publish_first_commit(sequence)")
            .expect("publication")
            < execution
                .find("completion.send(result)")
                .expect("caller completion")
    );
}

#[test]
fn bootstrap_audit_proof_is_sealed_and_nonserializable() {
    let production_source = AUDIT_SOURCE
        .split_once("#[cfg(test)]")
        .map_or(AUDIT_SOURCE, |(production, _)| production);

    assert!(production_source.contains("pub struct BootstrapCompoundAuditProof"));
    assert!(production_source.contains("_private: BootstrapCompoundAuditProofSeal"));
    for forbidden in [
        "derive(Clone",
        "derive(Copy",
        "derive(Default",
        "impl Default for BootstrapCompoundAuditProof",
        "Serialize",
        "Deserialize",
        "Message",
        "Encode",
        "Decode",
    ] {
        assert!(
            !production_source.contains(forbidden),
            "bootstrap proof gains forbidden capability through {forbidden}"
        );
    }
}

#[test]
fn initialization_transition_has_one_private_call_site_and_no_handle_escape() {
    let production_source = INITIALIZATION_SOURCE
        .split_once("#[cfg(test)]")
        .map_or(INITIALIZATION_SOURCE, |(production, _)| production);
    assert_eq!(
        production_source.matches(".initialize_database(").count(),
        1
    );
    assert!(production_source.contains("pub fn probe(self)"));
    assert!(production_source.contains("Existing(InitializedDatabase<Storage>)"));
    assert!(production_source.contains("Storage: StructuralEvidenceOpen"));
    assert_eq!(
        production_source
            .matches("pub fn begin_structural_evidence(")
            .count(),
        1
    );
    for forbidden in [
        "impl DatabaseInitializationPort for",
        "into_inner",
        "into_storage",
        "storage_mut",
        "pub fn storage",
    ] {
        assert!(
            !production_source.contains(forbidden),
            "initialization wrapper leaks or duplicates storage authority through {forbidden}"
        );
    }
}

#[test]
fn response_wrapper_does_not_introduce_a_persisted_replay_record() {
    assert!(OUTCOME_SOURCE.contains("stored_outcome: StoredOutcomeV1"));
    assert!(OUTCOME_SOURCE.contains("CommittedOutcomeDisposition"));
    for forbidden in [
        "StoredReplay",
        "StoredCommittedOutcome",
        "StoredEnvelope",
        "riffdb_proto",
        "prost::",
        "encode_to_vec",
        "decode(",
    ] {
        assert!(
            !OUTCOME_SOURCE.contains(forbidden),
            "response wrapper crosses a durable-format boundary through {forbidden}"
        );
    }
}

#[test]
fn conflict_path_collections_iterate_in_deterministic_order() {
    // ADR-0113 hygiene: the conflict-detection and grouping path must never
    // observe hash-randomized iteration order. The whole file is pinned —
    // including its unit tests — so a HashSet/HashMap can never creep back
    // into grouping, footprint, or exact-access compatibility logic.
    for forbidden in ["HashSet", "HashMap"] {
        assert!(
            !COMMAND_EXECUTION_SOURCE.contains(forbidden),
            "command_execution.rs reintroduced hash-randomized collection {forbidden}"
        );
    }
    for required in [
        "keys: std::collections::BTreeSet<riffdb_types::ConflictKey>",
        "reads: std::collections::BTreeSet<EntityTarget>",
        "writes: std::collections::BTreeSet<EntityTarget>",
    ] {
        assert!(
            COMMAND_EXECUTION_SOURCE.contains(required),
            "conflict grouping lost its ordered collection shape: {required}"
        );
    }
}

#[test]
fn evaluation_worker_count_is_an_explicit_input_with_one_ambient_default() {
    let production = production_source(COMMAND_EXECUTION_SOURCE);
    // Exactly one ambient parallelism read survives, inside the named
    // production default; the pool constructor takes the count explicitly.
    assert_eq!(
        production.matches("available_parallelism").count(),
        1,
        "ambient parallelism may be read only by production_worker_count"
    );
    let default_body = function_body(production, "pub(super) fn production_worker_count()");
    assert!(default_body.contains("available_parallelism"));
    assert!(production.contains(
        "pub(super) fn new<Repository>(repository: Repository, worker_count: usize) -> Result<Self, ()>"
    ));
    assert!(
        !AUDIT_EXECUTOR_SOURCE.contains("available_parallelism"),
        "coordinator start must take the production default through the pool seam"
    );
    assert!(
        AUDIT_EXECUTOR_SOURCE.contains("CommandEvaluationPool::production_worker_count()"),
        "coordinator start lost the explicit production worker-count default"
    );
}

#[test]
fn prepared_command_workers_carry_no_commit_or_storage_authority() {
    let execution = production_source(COMMAND_EXECUTION_SOURCE);
    let task = execution
        .split_once("enum CommandEvaluationTask {")
        .expect("preparation task")
        .1
        .split_once("pub(super) struct CommandEvaluationPool {")
        .expect("preparation task end")
        .0;
    for forbidden in [
        "CommandCandidate",
        "DeferredCommandEpoch",
        "StorageCandidate",
        "DetachedCommandGroupBatch",
        "DetachedCheckedCommitCandidate",
        "RetainedDetachedCommand",
        "DetachedCommandReservationV1",
    ] {
        assert!(
            !task.contains(forbidden),
            "preparation task gained forbidden authority `{forbidden}`"
        );
    }
    assert!(
        execution.contains("Published(Vec<(AcquiredCommandAttempt, AdmissionLookupResultV1)>)")
    );
    assert!(
        execution.contains("WriterPrivate(Vec<(AcquiredCommandAttempt, WriterPrivateCapture)>)")
    );
    assert!(task.contains("input: CommandEvaluationTaskInput"));
    assert!(task.contains("preparations: Vec<DetachedRecordPreparation>"));
    assert!(task.contains("Vec<Result<PreparedDetachedRecordGraph, ()>>"));
    assert!(execution.contains(".prepare_body()"));

    let record_preparation = function_body(
        production_source(COMMAND_RECORDS_SOURCE),
        "pub(super) fn prepare_detached_record_graph(",
    );
    assert!(record_preparation.contains("build_atomic_command_record_set("));
    for forbidden in [
        "assign_sequence",
        ".detach(",
        ".stage(",
        "stage_detached_group",
        ".seal(",
        ".fence(",
    ] {
        assert!(
            !record_preparation.contains(forbidden),
            "detached record preparation gained forbidden authority `{forbidden}`"
        );
    }

    let detached_driver = function_body(
        execution,
        "async fn drive_detached_writer_private_group<P>(",
    );
    let detach = detached_driver
        .find("detach_evaluated_command_on_empty(")
        .expect("ordered detachment");
    let prepare = detached_driver
        .find("evaluation_pool.prepare_detached(")
        .expect("bounded record preparation");
    let stage = detached_driver
        .find("empty.stage_detached_group(")
        .expect("ordered storage apply");
    assert!(detach < prepare && prepare < stage);

    let private_capture = function_body(
        execution,
        "fn capture_writer_private_snapshots<B>(\n    batch: &B,",
    );
    assert!(private_capture.contains("read_transaction_local_discovery"));
    assert!(private_capture.contains("complete_transaction_local_snapshot"));
    for forbidden in [
        "assign_sequence",
        ".stage(",
        ".seal(",
        "commit_sequence",
        "CheckedPreparedCommandGroup",
    ] {
        assert!(
            !private_capture.contains(forbidden),
            "writer-private snapshot capture gained forbidden authority `{forbidden}`"
        );
    }

    let group_driver = function_body(execution, "async fn drive_command_execution_group<P>(");
    assert!(group_driver.contains("groups.len() == 1"));
    assert!(group_driver.contains("parallel_writer_private"));

    let prepared = production_source(COMMAND_INDEX_SOURCE);
    let body = function_body(
        prepared,
        "pub(super) fn prepare_command_body(\n    attempt: &crate::command_attempt::EvaluatedCommandAttempt,\n)",
    );
    for forbidden in [
        "assign_sequence",
        ".stage(",
        ".seal(",
        "commit_sequence",
        "DeferredCommandEpoch",
        "CommandCandidate",
    ] {
        assert!(
            !body.contains(forbidden),
            "deterministic preparation gained forbidden authority `{forbidden}`"
        );
    }
    assert!(body.contains("validate_transaction_current_command_parts"));
    assert!(body.contains("derive_grammar_v1_indexes"));

    let validation = production_source(COMMAND_VALIDATION_SOURCE);
    let consume = validation
        .find("attempt.take_prepared_mutation_positions()")
        .expect("prepared proof consumption");
    let materialized = validation[..consume]
        .rfind("MaterializedTransactionCurrentState")
        .expect("fresh transaction-current proof precedes consumption");
    assert!(materialized < consume);
}
