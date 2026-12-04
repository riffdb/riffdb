#![forbid(unsafe_code)]

//! Dependency and readiness-boundary guards for the concrete redb adapter.

use std::fs;
use std::path::{Path, PathBuf};

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: impl AsRef<Path>) -> String {
    fs::read_to_string(path).expect("architecture input is readable UTF-8")
}

fn rust_sources() -> String {
    let source = crate_root().join("src");
    let mut paths = Vec::new();
    collect_rust_sources(&source, &mut paths);
    paths.sort();
    paths.into_iter().map(read).collect::<Vec<_>>().join("\n")
}

fn collect_rust_sources(path: &Path, sources: &mut Vec<PathBuf>) {
    if path.is_file() {
        if path.extension().is_some_and(|extension| extension == "rs") {
            sources.push(path.to_owned());
        }
        return;
    }
    if !path.is_dir() {
        return;
    }
    let mut entries = fs::read_dir(path)
        .expect("read architecture source directory")
        .map(|entry| entry.expect("architecture source entry").path())
        .collect::<Vec<_>>();
    entries.sort();
    for entry in entries {
        collect_rust_sources(&entry, sources);
    }
}

fn production_source(path: impl AsRef<Path>) -> String {
    read(path)
        .split("\n#[cfg(test)]\nmod tests")
        .next()
        .expect("production source prefix")
        .split("\n#[cfg(test)]\nmod paired_derived_tests")
        .next()
        .expect("production source prefix")
        .to_owned()
}

fn without_whitespace(source: &str) -> String {
    source.split_whitespace().collect()
}

fn compact_function(source: &str, name: &str) -> String {
    let mut functions = production_functions(source)
        .into_iter()
        .filter(|(candidate, _)| candidate == name);
    let (_, body) = functions
        .next()
        .unwrap_or_else(|| panic!("architecture owner {name} is present"));
    assert!(functions.next().is_none(), "{name} identifies one owner");
    without_whitespace(&body)
}

#[test]
// req: REP-003, REC-001, STO-012
fn v3_checkpoint_receipt_rechecks_physical_audit_bound_from_its_own_pin() {
    let source = without_whitespace(&production_source(
        crate_root().join("src/validated_prefix.rs"),
    ));
    let planner = source
        .split_once("fnplan_checkpoint_receipt(")
        .unwrap()
        .1
        .split_once("fnfingerprint_from_head_table(")
        .unwrap()
        .0;
    assert!(planner.contains("base.audit_sequence_bound()!=last_audit_sequence(transaction)?.map_or(0,AdministrationSequence::get)"));
    assert!(planner.contains(
        "base.audit_sequence_bound()>frontier.administration().map_or(0,|sequence|sequence.get())"
    ));
    assert!(!planner.contains("begin_read("));
    assert!(!planner.contains("begin_write("));
}

#[test]
// req: REP-003, REC-001, PERF-007
fn v3_startup_streams_retained_history_only_after_the_bounded_clean_return() {
    let startup = production_source(crate_root().join("src/startup.rs"));
    let begin = startup
        .split_once("fn begin_structural_evidence_for(")
        .unwrap()
        .1
        .split_once("impl StructuralEvidenceSession")
        .unwrap()
        .0;
    // The one bounded return (the ADR-0182 bounded dirty path; no startup
    // reuses a clean certificate, ADR-0399) precedes the complete
    // retained-history walk, and the full session's retention validation
    // follows it. The bounded dirty branch re-validates the retention
    // bindings itself before its own return.
    let bounded = begin
        .rfind("return Ok(RedbStructuralEvidenceSession")
        .unwrap();
    assert_eq!(
        begin
            .matches("return Ok(RedbStructuralEvidenceSession")
            .count(),
        1
    );
    let full = begin
        .find("validate_retained_history(transaction)")
        .unwrap();
    let retention = full
        + begin[full..]
            .find("crate::retention::load_watermark(transaction)")
            .unwrap();
    assert!(bounded < full && full < retention);
    assert_eq!(begin.matches("validate_retained_history(").count(), 1);
    assert!(!begin.contains("begin_write("));
    assert!(!begin.contains(".commit("));
    let inventory = startup
        .split_once("fn validate_table_inventory(")
        .unwrap()
        .1
        .split_once("fn table_len(")
        .unwrap()
        .0;
    assert!(inventory.contains("crate::store::v3_layout::exact_current_tables"));
    assert!(inventory.contains("read_checkpoint_roots(transaction)"));
    assert!(!inventory.contains("validate_retained_history"));
    let roots = production_source(crate_root().join("src/changelog_v3_roots.rs"));
    let full = roots
        .split_once("fn validate_retained_history_with_admission(")
        .unwrap()
        .1
        .split_once("pub(crate) fn read_checkpoint_roots_for_write(")
        .unwrap()
        .0;
    assert!(full.contains("table.iter()"));
    assert!(!full.contains(".collect"));
    assert!(!full.contains(".to_vec()"));
    assert!(!full.contains("begin_read("));
}

#[test]
// req: STO-023, REC-001, REC-002, REC-004, PERF-019
fn graceful_close_drops_immutable_classification_before_one_final_write_transaction() {
    let store_owner = production_source(crate_root().join("src/store.rs"));
    assert!(store_owner.contains("#[path = \"store_graceful_close.rs\"]"));
    let store = production_source(crate_root().join("src/store_graceful_close.rs"));
    // The compatibility wrapper and pre-drain eligibility probe are separate
    // functions. Inspect only the real owner retained under the locator drain.
    let close = compact_function(&store, "complete_graceful_close_under_locator_drain");
    let read = close
        .find("letread=matchself.database.begin_read()")
        .expect("immutable classification view");
    let classify = close
        .find("classify_graceful_checkpoint(")
        .expect("checkpoint classification");
    let drop_read = close.find("drop(read)").expect("classification view drop");
    let begin = close
        .find("self.database.begin_write()")
        .expect("one independent final write");
    let clean = close
        .find("write_final_clean_close_lifecycle_after_barrier(write)")
        .expect("same write enters CLEAN");
    assert!(read < classify && classify < drop_read && drop_read < begin && begin < clean);
    assert_eq!(close.matches("begin_write()").count(), 1);
    assert_eq!(close.matches("begin_read()").count(), 2);
    let probe = close
        .find("follower_lifecycle::is_attached(&read)")
        .unwrap();
    let refusal = close.find("if!matches!(source,Ok(false))").unwrap();
    let barrier = close
        .find("self.complete_graceful_close_barrier()")
        .unwrap();
    // The probe's owned read is dropped by and_then before either the barrier
    // or its separate immutable checkpoint classification view is opened.
    assert!(close.contains(".and_then(|read|crate::follower_lifecycle::is_attached(&read));"));
    assert!(probe < refusal && refusal < barrier && barrier < read);

    let final_clean = store
        .split_once("fn write_final_clean_close_lifecycle_after_barrier")
        .expect("final CLEAN helper")
        .1
        .split_once("fn read_commit_tail_from_write")
        .expect("bounded tail helper")
        .0;
    assert!(!final_clean.contains("begin_read()"));
    assert!(!final_clean.contains("begin_write()"));
    assert!(final_clean.contains("bounded_state_binding_hash_for_write"));

    let checkpoint = production_source(crate_root().join("src/validated_prefix.rs"));
    let classifier = checkpoint
        .split_once("pub(crate) fn classify_graceful_checkpoint")
        .expect("bounded classifier")
        .1
        .split_once("/// Builds and durably writes")
        .expect("checkpoint writer follows classifier")
        .0;
    for forbidden in [
        ".iter()",
        ".last()",
        "command_authority_head",
        "decode_command_segment",
        "decode_entity",
        "build_checkpoint_from_snapshot",
        "replace_checkpoint_entity_heads",
        ".to_vec()",
    ] {
        assert!(
            !classifier.contains(forbidden),
            "classifier must not reach population key/value path {forbidden}"
        );
    }
    let cardinalities = checkpoint
        .split_once("fn counts_from_durable_cardinalities")
        .expect("graceful cardinality helper")
        .1
        .split_once("fn retained_snapshot")
        .expect("cardinality helper end")
        .0;
    for forbidden in [".iter()", ".last()", "decode_", ".value()"] {
        assert!(
            !cardinalities.contains(forbidden),
            "graceful cardinality helper must not read population content via {forbidden}"
        );
    }
}

#[test]
// req: REP-003, REC-001, STO-012
fn v3_lifecycle_receipts_use_the_existing_final_transaction_without_recursive_rows() {
    let helper = without_whitespace(&production_source(
        crate_root().join("src/store_changelog_lifecycle.rs"),
    ));
    assert!(!helper.contains("begin_write("));
    assert!(!helper.contains(".commit("));
    assert!(!helper.contains(".insert("));
    assert!(helper.contains("ChangelogAttributionV3::CleanClose"));
    assert!(helper.contains("ChangelogAttributionV3::DirtyActivation"));
    assert!(helper.contains("Vec::new()"));
    assert!(helper.contains("read_checkpoint_roots_for_write(transaction)"));
    assert!(helper.contains(".allocate_one()"));
    let store = without_whitespace(&production_source(crate_root().join("src/store.rs")));
    let dirty = store
        .split_once("pub(crate)fnadvance_dirty_lifecycle_before_activation(")
        .unwrap()
        .1
        .split_once("pub(crate)fncommit_durable(")
        .unwrap()
        .0;
    assert_eq!(dirty.matches("begin_write()").count(), 1);
    assert_eq!(dirty.matches("self.commit_durable(transaction)").count(), 1);
    assert!(
        dirty.find("changelog_lifecycle::prepare(").unwrap()
            < dirty
                .find("meta.insert(META_CLEAN_CLOSE_LIFECYCLE")
                .unwrap()
    );
    assert!(
        dirty.find("receipt.stage(&transaction)").unwrap()
            < dirty.find("self.commit_durable(transaction)").unwrap()
    );
    let close = without_whitespace(&production_source(
        crate_root().join("src/store_graceful_close.rs"),
    ));
    let clean = close
        .split_once("fnwrite_final_clean_close_lifecycle_after_barrier(")
        .unwrap()
        .1
        .split_once("fnread_commit_tail_from_write(")
        .unwrap()
        .0;
    assert!(!clean.contains("begin_write("));
    assert_eq!(clean.matches("self.commit_durable(write)").count(), 1);
    assert!(
        clean.find("changelog_lifecycle::prepare(").unwrap()
            < clean
                .find("meta.insert(META_CLEAN_CLOSE_LIFECYCLE")
                .unwrap()
    );
    assert!(
        clean.find("receipt.stage(&write)").unwrap()
            < clean.find("self.commit_durable(write)").unwrap()
    );
    let after = clean.split_once("self.commit_durable(write)").unwrap().1;
    assert!(!after.contains("open_table("));
    assert!(!after.contains(".stage("));
    assert!(!after.contains(".insert("));
}

#[test]
fn production_sized_storage_tests_never_allocate_under_the_ambient_temp_directory() {
    let mut paths = Vec::new();
    for relative in [
        "src",
        "tests",
        "benches",
        "../../tests/storage_recovery",
        "../../tests/service_audit_recovery",
    ] {
        collect_rust_sources(&crate_root().join(relative), &mut paths);
    }
    for path in paths {
        if path == crate_root().join("tests/architecture.rs") {
            continue;
        }
        let source = read(&path);
        assert!(
            !source.contains("std::env::temp_dir()") && !source.contains("env::temp_dir()"),
            "production-sized redb tests must allocate below the test data root (riffdb_bench_root::test_data_root), not the ambient temp directory: {}",
            path.display()
        );
    }
}

#[test]
// req: STO-001
fn dependency_surface_keeps_redb_private_and_excludes_infrastructure_assemblies() {
    let manifest = read(crate_root().join("Cargo.toml"));
    assert!(manifest.contains("cap-std = { version = \"=4.0.3\", default-features = false }"));
    assert!(manifest.contains("redb = { version = \"=4.4.0\", default-features = false }"));
    assert!(manifest.contains("sha2 = { version = \"=0.11.1\", default-features = false }"));
    assert!(manifest.contains(
        "riffdb-catalog = { version = \"0.2.5\", path = \"../riffdb-catalog\", default-features = false }"
    ));
    let (dependencies, dev_dependencies) = manifest
        .split_once("[dev-dependencies]")
        .expect("redb manifest keeps normal and test-only dependencies separate");
    assert!(!dependencies.contains("riffdb-contract-compiler"));
    assert!(dev_dependencies.contains(
        "riffdb-contract-compiler = { version = \"0.2.5\", path = \"../riffdb-contract-compiler\", default-features = false }"
    ));
    for forbidden in ["criterion", "riffdb-contract-ir", "rmcp", "tokio", "tonic"] {
        assert!(
            !manifest.contains(forbidden),
            "redb adapter must not depend on {forbidden}"
        );
    }

    let public_root = read(crate_root().join("src/lib.rs"));
    assert!(!public_root.contains("pub use cap_std"));
    assert!(!public_root.contains("pub use redb"));
    assert!(!public_root.contains("extern crate redb"));
}

// req: DEP-001
#[test]
fn storage_backends_depend_only_on_storage_api_types_proto_and_catalog_driver() {
    let root = crate_root();
    let workspace = root
        .parent()
        .and_then(Path::parent)
        .expect("workspace root");
    for backend in ["riffdb-storage-redb"] {
        let manifest = read(workspace.join("crates").join(backend).join("Cargo.toml"));
        let dependencies = manifest
            .split_once("[dev-dependencies]")
            .map_or(manifest.as_str(), |(production, _)| production);
        for forbidden in ["riffdb-query-executor", "riffdb-query-ir", "riffdb-policy"] {
            assert!(
                !dependencies.contains(forbidden),
                "{backend} retains forbidden production dependency {forbidden}"
            );
        }
        assert!(
            dependencies.contains(
                "riffdb-projection = { version = \"0.2.5\", path = \"../riffdb-projection\", default-features = false, optional = true }"
            ),
            "{backend} keeps riffdb-projection gated behind projection-source-driver"
        );
    }
}

// req: DEP-001
#[test]
fn executor_owned_snapshot_pages_match_pre_inversion_fixtures() {
    let root = crate_root();
    let workspace = root
        .parent()
        .and_then(Path::parent)
        .expect("workspace root");
    let fixture_root = workspace.join("fixtures/query-executor/pre-inversion-v1");
    let manifest_path = fixture_root.join("manifest.sha256");
    assert!(
        manifest_path.is_file(),
        "capture the reviewed pre-inversion fixture bundle before moving execution"
    );
    let manifest = read(&manifest_path);
    assert_eq!(manifest.lines().count(), 28, "the reviewed corpus is exact");
    for line in manifest.lines() {
        let (_, name) = line
            .split_once("  ")
            .expect("sha256 manifest uses canonical two-space separation");
        assert!(
            fixture_root.join(name).is_file(),
            "manifest fixture is present: {name}"
        );
    }
    assert!(
        workspace
            .join("crates/riffdb-query-executor/src/storage_executor.rs")
            .is_file(),
        "the obligation remains fail-first until executor-over-storage exists"
    );
    let generator = read(workspace.join("scripts/generate-query-pre-inversion-fixtures"));
    assert!(generator.contains("diff -ru \"$fixture_root\" \"$generated\""));
    assert!(generator.contains("test \"$(find \"$generated\""));
    let redb_oracle = read(root.join("src/query.rs"));
    for parity in [
        "assert_eq!(inverted, snapshot)",
        "assert_eq!(inverted_second, second)",
        "assert_eq!(inverted_range_first, range_first)",
        "assert_eq!(inverted_range_second, range_second)",
        "assert_eq!(inverted_error, error)",
    ] {
        assert!(
            redb_oracle.contains(parity),
            "missing parity oracle: {parity}"
        );
    }
}

// req: DEP-001
#[test]
fn retired_storage_query_census_never_publishes_false_executor_measurements() {
    let census = riffdb_storage_redb::query_execute_census_v1();
    assert_eq!(census.total_count, 0);
    assert!(
        census
            .windows
            .iter()
            .all(|window| *window == Default::default())
    );
}

// req: DEP-002
#[test]
fn redb_startup_produces_evidence_only_and_drives_no_migration() {
    let startup = production_source(crate_root().join("src/startup.rs"));
    for forbidden in [
        "CatalogIndexMigrationInstruction",
        "read_index_migration_page",
        "apply_index_migration_batch",
        "finish_index_migration",
        "apply_index_migration_instruction",
    ] {
        assert!(
            !startup.contains(forbidden),
            "startup must produce evidence only and not own {forbidden}"
        );
    }
}

// req: PERF-019
#[test]
fn production_redb_cache_is_explicitly_bounded_on_every_authoritative_open() {
    let source = format!(
        "{}\n{}",
        read(crate_root().join("src/store.rs")),
        read(crate_root().join("src/store_open.rs")),
    );
    assert!(
        source.contains("const REDB_CACHE_SIZE_BYTES: usize = 4 * 1024 * 1024;"),
        "the derived sidecar retains its fixed small cache budget"
    );
    assert!(
        source.contains("const PRIMARY_REDB_CACHE_SIZE_BYTES: usize = 12 * 1024 * 1024;"),
        "the primary cache stays fixed and bounded under the unchanged PERF-019 lifecycle gates"
    );
    assert_eq!(
        source.matches("let mut builder = Builder::new();").count(),
        1,
        "authoritative opens must converge on one redb builder"
    );
    assert_eq!(
        source
            .matches("builder.set_cache_size(PRIMARY_REDB_CACHE_SIZE_BYTES);")
            .count(),
        1,
        "the authoritative redb builder must apply exactly one fixed cache budget"
    );
    assert_eq!(
        source
            .matches("let sidecar_cache = REDB_CACHE_SIZE_BYTES;")
            .count(),
        1
    );
    assert_eq!(
        source
            .matches("sidecar_builder.set_cache_size(sidecar_cache);")
            .count(),
        1
    );
    let physical = read(crate_root().join("src/maintenance/physical_scrub.rs"));
    assert_eq!(
        physical
            .matches("let mut builder = redb::Builder::new();")
            .count(),
        1
    );
    assert_eq!(
        physical
            .matches("builder.set_cache_size(crate::store::PRIMARY_REDB_CACHE_SIZE_BYTES);")
            .count(),
        1,
        "the private physical verifier must use the same bounded primary cache"
    );
}

// req: PERF-019
#[test]
fn dedicated_storage_threads_apply_the_fixed_stack_budget() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let library = std::fs::read_to_string(root.join("lib.rs")).expect("read storage library");
    assert!(library.contains("pub const RELEASE_THREAD_STACK_BYTES: usize = 384 * 1024;"));
    assert!(library.contains(
        "pub const PRODUCTION_THREAD_STACK_BYTES: usize = if cfg!(debug_assertions) {\n    1024 * 1024\n} else {\n    RELEASE_THREAD_STACK_BYTES\n};"
    ));
    for owner in [
        "command_segment_preparation.rs",
        "journal.rs",
        "store_journal_runtime.rs",
    ] {
        let source = std::fs::read_to_string(root.join(owner)).expect("read thread owner");
        assert!(
            source.contains(".stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)"),
            "{owner} must apply the fixed production stack budget"
        );
    }
    let adapter = read(root.join("changelog.rs"));
    assert!(!adapter.contains("std::thread"));
    assert!(!adapter.contains(".spawn("));
    let compatibility =
        read(root.join("../../../tests/storage_recovery/changelog_compatibility.rs"));
    assert!(compatibility.contains("#![cfg(test)]"));
    assert_eq!(compatibility.matches(".stack_size(384 * 1024)").count(), 2);
}

#[test]
// req: REC-001, REC-008
fn sha256_dependency_is_confined_to_reviewed_integrity_boundaries() {
    let source = crate_root().join("src");
    assert!(
        read(source.join("backup_owned_history.rs"))
            .contains("#[cfg(test)]\n#[path = \"backup_owned_history_tests.rs\"]\nmod tests;")
    );
    assert!(read(source.join("backup_publication_artifacts.rs")).contains(
        "#[cfg(all(test, unix))]\n#[path = \"backup_publication_artifacts_tests.rs\"]\nmod tests;"
    ));
    for entry in fs::read_dir(source).expect("read source directory") {
        let path = entry.expect("source entry").path();
        if path.file_name().is_some_and(|name| {
            matches!(
                name.to_str(),
                Some(
                    "backup.rs"
                        | "backup_owned_history.rs" // ADR-0299 original backup integrity owner.
                        | "backup_owned_history_tests.rs" // Same owner's test-only integrity checks.
                        | "backup_publication_artifacts_tests.rs" // ADR-0294 publication integrity tests.
                        | "source_usage_architecture_tests.rs"
                        | "benchmark_support.rs"
                        | "changelog_v3.rs" // ADR-0186 exact allocator precondition, no new primitive.
                        | "journal.rs"
                        | "migration_stage.rs"
                )
            )
        }) || path.extension().is_none_or(|extension| extension != "rs")
        {
            continue;
        }
        assert!(
            !read(&path).contains("sha2"),
            "sha2 must remain confined to reviewed integrity boundaries: {}",
            path.display()
        );
    }
    for path in ["src/maintenance/codec.rs", "src/maintenance/store.rs"] {
        assert!(
            read(crate_root().join(path)).contains("sha2"),
            "migration artifact integrity must retain SHA-256: {path}"
        );
    }
    assert!(
        read(crate_root().join("src/journal.rs")).contains("sha2"),
        "durability journal integrity must retain SHA-256"
    );
}

#[test]
// req: REC-001, REC-008
fn only_catalog_adapters_import_catalog_and_storage_never_imports_ir() {
    let sources = rust_sources();
    for forbidden in ["riffdb_contract_ir", "riffdb_invariant"] {
        assert!(
            !sources.contains(forbidden),
            "storage source must not contain {forbidden}"
        );
    }

    let source = crate_root().join("src");
    let startup = source.join("startup.rs");
    let startup_tests = source.join("startup/tests.rs");
    let prefix_catalog = source.join("command_prefix/catalog.rs");
    let offline_catalog = source.join("startup/offline_integrity.rs");
    let native_command_fixture = source.join("startup/native_source_command_fixture.rs");
    let staging_map_evaluate = source.join("maintenance/source_staging_map_evaluate.rs");
    let publication_tests = source.join("maintenance/publication_startup_tests.rs");
    assert!(
        read(source.join("maintenance/restored_readiness.rs")).contains(
            "#[cfg(test)]\n#[path = \"publication_startup_tests.rs\"]\nmod native_transfer_tests;"
        )
    );
    let mut paths = Vec::new();
    collect_rust_sources(&source, &mut paths);
    for path in paths {
        // ADR-0289 retains the catalog validator's existing proof in this one
        // closed offline adapter; storage still owns no catalog interpretation.
        if path != offline_catalog {
            assert!(
                !read(&path).contains("ValidatedCatalogHistory"),
                "only the closed offline adapter may retain the catalog proof: {}",
                path.display()
            );
        }
        if path == startup
            || path == startup_tests
            || path == prefix_catalog
            || path == offline_catalog
            || path == native_command_fixture
            || path == staging_map_evaluate
            || path == publication_tests
            || path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().ends_with("_tests.rs"))
        {
            continue;
        }
        assert!(
            !imports_catalog_crate(&production_source(&path)),
            "only startup and prefix catalog adapters may import catalog: {}",
            path.display()
        );
    }

    // Retention grants no public proof constructor, operational ports or
    // migration capability, and the original exact catalog/session join stays.
    let offline = without_whitespace(&production_source(offline_catalog));
    assert!(offline.contains("pub(crate)structCompleteLogicalValidation"));
    assert!(offline.contains("catalog:riffdb_catalog::ValidatedCatalogHistory"));
    assert!(
        offline.contains("self.catalog.matches(snapshot.database_id,snapshot.open_session_id)")
    );
    assert!(offline.contains("Self::validate_complete_session(session)?.into_receipt()"));
    assert!(!read(crate_root().join("src/lib.rs")).contains("CompleteLogicalValidation"));
    for forbidden in [
        "RedbOperationalPorts",
        "into_operational_after_catalog_validation",
        "CatalogIndexMigration",
    ] {
        assert!(
            !offline.contains(forbidden),
            "offline catalog evidence cannot grant {forbidden}"
        );
    }

    // Prefix validation is a read-only catalog call; it cannot drive migration.
    let prefix = read(prefix_catalog);
    assert!(prefix.contains("validate_command_prefix_index_images_with_writer_v1"));
    assert!(!prefix.contains("CatalogIndexMigration"));
    // ADR-0399: no startup source drives an index migration.
    assert!(
        !rust_sources().contains("CatalogIndexMigration"),
        "storage source drives a catalog index migration"
    );
}

#[test]
fn public_root_exports_no_migration_intermediate_or_apply_surface() {
    let public_root = read(crate_root().join("src/lib.rs"));
    for forbidden in [
        "RedbIndexMigrationPage",
        "RedbIndexMigrationRow",
        "RedbIndexMigrationBundleRead",
        "RedbIndexMigrationBatch",
        "RedbIndexMigrationExactEnd",
    ] {
        assert!(
            !public_root.contains(forbidden),
            "public backend root must not export {forbidden}"
        );
    }
}

#[test]
fn command_segment_preparation_workers_hold_no_authoritative_port() {
    let source = production_source(crate_root().join("src/command_segment_preparation.rs"));
    for forbidden in [
        "redb::",
        "RedbWriteAccess",
        "WriteTransaction",
        "ReadTransaction",
        "ApplicationSequenceAllocator",
        "DeferredCommandFence",
        "ExclusiveGate",
        "JournalRuntime",
        "StorageError",
        "assign_commit",
        "put_command",
        "publish",
    ] {
        assert!(
            !source.contains(forbidden),
            "command-segment preparation gained forbidden authority through {forbidden}"
        );
    }
    assert!(source.contains("MAX_COMMAND_SEGMENT_PREPARATION_WORKERS: usize = 8"));
    assert!(source.contains("capsules.len() <= 1 || self.worker_count == 0"));
}

#[test]
// req: PERF-007
fn only_operational_ports_implement_semantic_runtime_traits() {
    let sources = rust_sources();
    for forbidden in [
        "impl SnapshotReader for RedbStore",
        "impl AdmissionRepository for RedbStore",
        "impl ApplicationCommandTransactionPort for RedbStore",
        "impl SnapshotReader for RedbDormantPorts",
        "impl AdmissionRepository for RedbDormantPorts",
        "impl ApplicationCommandTransactionPort for RedbDormantPorts",
    ] {
        assert!(
            !sources.contains(forbidden),
            "readiness bypass: {forbidden}"
        );
    }
    assert!(sources.contains("impl SnapshotReader for RedbOperationalPorts"));
    assert!(sources.contains("impl ApplicationCommandTransactionPort for RedbOperationalPorts"));
    assert!(sources.contains("impl DeferredCommandEpochPort for RedbOperationalPorts"));
}

#[test]
fn unpublished_epoch_state_has_no_committed_result_escape_hatch() {
    let api = read(crate_root().join("../riffdb-storage-api/src/command_txn.rs"));
    let unpublished = api
        .split_once("pub struct UnpublishedAuditedBatchV1")
        .expect("unpublished batch type")
        .1
        .split_once("impl AuditedCommittedBatchV1")
        .expect("unpublished batch implementation end")
        .0;
    assert!(!unpublished.contains("AuditedCommittedBatchV1"));
    assert!(!unpublished.contains("CommittedBatchV1"));
    assert!(!unpublished.contains("impl Clone"));

    let application = production_source(crate_root().join("src/application.rs"));
    let deferred = application
        .split_once("impl DeferredNonEmptyCommandBatch for RedbNonEmptyBatch")
        .expect("redb deferred batch implementation")
        .1;
    assert!(deferred.contains("apply_unpublished"));
    assert!(!deferred.contains("commit_for_with_delta"));
}

#[test]
fn entity_history_never_commits_without_walkable_transition_capsules() {
    let application = production_source(crate_root().join("src/application.rs"));
    let direct_commit = application
        .split_once("impl NonEmptyCommandBatch for RedbNonEmptyBatch")
        .expect("redb nonempty batch implementation")
        .1
        .split_once("fn commit_with_service_audit_transitions(")
        .expect("storage-only commit implementation end")
        .0;
    let refusal = direct_commit
        .find("capsule_entity_transitions")
        .expect("WP-608 entity-transition refusal");
    let materialization = direct_commit
        .find("materialize_uncapsulated_command_rows")
        .expect("retained uncapsulated row materialization");
    assert!(
        refusal < materialization,
        "entity-bearing uncapsulated batches must refuse before durable row materialization"
    );
    assert!(direct_commit.contains("StorageErrorKind::InvariantViolation"));
}

#[test]
fn terminal_staging_reuses_the_same_transaction_current_admission_proof() {
    let application = production_source(crate_root().join("src/application.rs"));
    let apply = application
        .split_once("fn apply_record_set(")
        .expect("record staging function")
        .1
        .split_once("\nfn stage_application_allocator(")
        .expect("record staging body")
        .0;
    assert!(!apply.contains("read_admission("));
    assert!(!apply.contains("matching_admissions("));

    let candidate = application
        .split_once("fn recheck_admission(")
        .expect("candidate transaction-current recheck")
        .1
        .split_once("impl CommandCandidateStateRead")
        .expect("candidate recheck body")
        .0;
    assert!(candidate.contains("read_candidate_admission("));
    assert!(candidate.contains("matching_candidate_admissions("));
}

#[test]
// req: PERF-019
fn startup_fast_path_does_not_rebuild_whole_history_accelerators() {
    let startup = production_source(crate_root().join("src/startup.rs"));
    let scan_core = production_source(crate_root().join("src/startup/scan_core.rs"));
    let samples = startup
        .split_once("fn run_checkpoint_sample_windows_with_owner(")
        .expect("checkpoint sampler")
        .1
        .split_once("\nfn copy_structural_row(")
        .expect("checkpoint sampler end")
        .0;
    assert!(!samples.contains("command_capsule_cache_from_segments"));
    assert!(!samples.contains("command_audit_cache_from_segments"));
    assert!(samples.contains("inspect_event_row"));
    assert!(samples.contains("inspect_audit_row_with_owner"));

    let cursor = scan_core
        .split_once("pub(super) fn next_structural_row_raw(")
        .expect("structural cursor")
        .1;
    assert!(
        !cursor.contains("ensure_command_cache"),
        "opening an empty checkpoint-truncated audit phase must not decode command history"
    );

    let index = startup
        .split_once("fn inspect_index_row(")
        .expect("index inspector")
        .1
        .split_once("\nfn inspect_epoch_row(")
        .expect("index inspector end")
        .0;
    assert!(index.contains("binding_bundles.contains"));
    assert!(!index.contains("open_table"));
}

#[test]
fn startup_full_validation_reuses_exact_embedded_command_authority() {
    let startup = production_source(crate_root().join("src/startup.rs"));
    let scan_core = production_source(crate_root().join("src/startup/scan_core.rs"));
    // The complete walk keeps only a compact audit index and resolves each
    // command on demand; the decoded whole history is never retained.
    let history = production_source(crate_root().join("src/startup/command_history.rs"));
    // ADR-0263 Amendment 3: a history stub is resolved first; the resolved
    // segment is still decoded by the exact embedded-authority decoder, through
    // the walk's byte-keyed segment memo (ADR-0286).
    assert!(history.contains("crate::command_authority::decode_retained_segment(row, segments)"));
    let authority = production_source(crate_root().join("src/command_authority.rs"));
    assert!(authority.contains("crate::history_stub::decode_retained_segment(row)"));
    let stubs = production_source(crate_root().join("src/history_stub.rs"));
    assert!(stubs.contains("crate::command_prefix::decode_segment(&resolved)"));
    assert!(history.contains("if self.last_claimed.is_some_and(|last| sequence <= last)"));
    assert!(history.contains("return Err(corrupt())"));
    assert!(history.contains("const RECENT_COMMANDS: usize"));
    let retained = history
        .split_once("pub(super) struct CommandHistory {")
        .expect("history state")
        .1
        .split_once("\n}")
        .expect("history state end")
        .0;
    assert!(
        !retained.contains("BTreeMap") && !retained.contains("HashMap"),
        "the history retains no whole-history map"
    );
    let cache = scan_core
        .split_once("pub(super) fn ensure_command_cache(")
        .expect("command cache")
        .1
        .split_once("\n    pub(super) fn ensure_publication_audit_cache(")
        .expect("command cache end")
        .0;
    // ADR-0287: the history is built by the single COMMITS pass that also
    // serves the entity chains and the historical plan's commit plans.
    assert!(cache.contains("self.build_command_history_with_companions(floor)"));
    let single = startup
        .split_once("fn single_commit_pass(")
        .expect("single commit pass")
        .1
        .split_once(
            "
}
",
        )
        .expect("single commit pass end")
        .0;
    assert!(single.contains("command_history::CommandHistory::build("));
    assert!(single.contains(
        "command_history::CommandHistoryBuilder::new(floor, MAX_STARTUP_EVIDENCE_INDEX_BYTES)"
    ));

    let commit = startup
        .split_once("fn inspect_commit_row(")
        .expect("commit inspector")
        .1
        .split_once("\nfn inspect_provenance_row(")
        .expect("commit inspector end")
        .0;
    assert!(commit.contains("loaded.embedded"));
    assert!(commit.contains("command_capsule_graph_is_reciprocal"));
    assert!(!commit.contains("plan_bundle_exists"));

    let audit = startup
        .split_once("fn inspect_cached_command_audit_row(")
        .expect("cached audit inspector")
        .1
        .split_once("\nfn inspect_audit_row_with_owner")
        .expect("cached audit inspector end")
        .0;
    assert!(audit.contains("loaded.embedded"));
    assert!(audit.contains("history.audit(transaction, command.peer_sequence)"));
    assert!(!audit.contains("command_member_at"));
}

#[test]
fn startup_publication_validation_uses_one_shared_audit_pass() {
    let startup = production_source(crate_root().join("src/startup.rs"));
    let scan_core = production_source(crate_root().join("src/startup/scan_core.rs"));
    let builder = startup
        .split_once("fn build_publication_audit_cache_impl<O: EvidenceAuditReadOwnerV1>(")
        .expect("publication cache builder")
        .1
        .split_once("\nfn inspect_event_consumer_row(")
        .expect("publication cache builder end")
        .0;
    assert_eq!(builder.matches("audit.iter()").count(), 1);
    assert!(builder.contains("decode_non_command_administration_audit"));
    assert!(builder.contains("record.administration_sequence() != sequence"));
    assert!(builder.contains("MAX_STARTUP_EVIDENCE_INDEX_BYTES"));

    let dispatch = scan_core
        .split_once("pub(super) fn inspect_structural_forward(")
        .expect("structural dispatch")
        .1
        .split_once("\n    pub(super) fn ensure_command_cache(")
        .expect("structural dispatch end")
        .0;
    assert!(dispatch.contains("ensure_publication_audit_cache"));
    assert!(dispatch.contains("publication_audits: self.publication_audits"));

    for helper in [
        "fn bundle_has_activation_cached(",
        "fn query_module_has_activation_cached(",
        "fn query_module_record_is_reciprocal_cached(",
        "fn catalog_record_is_reciprocal_cached(",
        "fn active_catalog_matches_last_activation_cached(",
        "fn inspect_reactive_module_row_cached(",
    ] {
        let body = startup
            .split_once(helper)
            .unwrap_or_else(|| panic!("missing cached helper {helper}"))
            .1
            .split_once("\nfn ")
            .unwrap_or_else(|| panic!("missing cached helper end {helper}"))
            .0;
        assert!(!body.contains("open_table(AUDIT)"), "{helper}");
        assert!(
            !body.contains("decode_non_command_administration_audit"),
            "{helper}"
        );
    }
}

#[test]
fn checkpoint_prefix_skips_before_building_the_command_history_cache() {
    let startup = production_source(crate_root().join("src/startup.rs"));
    let scan_core = production_source(crate_root().join("src/startup/scan_core.rs"));
    let dispatch = scan_core
        .split_once("pub(super) fn inspect_structural_forward(")
        .expect("structural dispatch")
        .1
        .split_once("\n    pub(super) fn ensure_command_cache(")
        .expect("structural dispatch end")
        .0;
    let terminal_branch = dispatch
        .split_once("if phase == 8")
        .expect("terminal phase")
        .1
        .split_once("if let Some(checkpoint)")
        .expect("terminal phase end")
        .0;
    assert!(!terminal_branch.contains("ensure_command_cache"));
    assert!(dispatch.contains("if phase == 21"));
    assert!(!dispatch.contains("matches!(phase, 21 | 22)"));
    assert!(!startup.contains("fn inspect_cached_command_audit_request_row("));

    let request_index = startup
        .split_once("fn inspect_audit_by_request_row(")
        .expect("audit request inspector")
        .1
        .split_once("\nconst MAX_STARTUP_EVIDENCE_INDEX_BYTES")
        .expect("audit request inspector end")
        .0;
    assert!(request_index.contains("service_link_is_valid"));
    assert!(!request_index.contains("ensure_command_cache"));

    let terminal = scan_core
        .split_once("pub(super) fn inspect_terminal_row_with_census(")
        .expect("terminal inspector")
        .1
        .split_once("\n    pub(super) fn inspect_entity_row_with_chains(")
        .expect("terminal inspector end")
        .0;
    let checkpoint_skip = terminal
        .find("class.is_prefix_outcome")
        .expect("checkpoint terminal classification");
    let command_cache = terminal
        .find("self.ensure_command_cache()")
        .expect("suffix command cache");
    assert!(checkpoint_skip < command_cache);

    let allocator = startup
        .split_once("fn administration_allocator_matches(")
        .expect("administration allocator")
        .1
        .split_once("\nfn read_active_pointer(")
        .expect("administration allocator end")
        .0;
    assert!(allocator.contains("checkpoint.retained.next_administration_sequence"));
    assert!(allocator.contains("Excluded(lower.as_slice()), Unbounded"));
    assert!(allocator.contains("derived.derived_sequences().peekable()"));
    assert!(!startup.contains("fn command_audit_cache_from_segments("));

    let header_dispatch = dispatch
        .split_once("if position == 0")
        .expect("header dispatch")
        .1
        .split_once("if self.structural_cursors.is_none()")
        .expect("header dispatch end")
        .0;
    assert!(header_dispatch.contains("self.ensure_command_cache()?"));
    assert!(header_dispatch.contains("&self.command_history"));
}

#[test]
fn partial_contract_migration_reopen_is_confined_to_the_witness_gate() {
    let mut paths = Vec::new();
    collect_rust_sources(&crate_root().join("src"), &mut paths);
    // Test modules and the feature-gated stopped-file fixture deliberately
    // exercise this private constructor without an operational witness.
    let sources = paths
        .into_iter()
        .filter(|path| {
            !path.components().any(|part| part.as_os_str() == "tests")
                && path.file_name().is_none_or(|name| {
                    name != "fixtures.rs" && !name.to_string_lossy().ends_with("_tests.rs")
                })
        })
        .map(production_source)
        .collect::<Vec<_>>()
        .join("\n");
    let sources = without_whitespace(&sources);
    assert_eq!(
        sources.matches("fninto_contract_migration_ports(").count(),
        1,
        "one private constructor owns the dormant-port bypass"
    );
    assert_eq!(
        sources.matches(".into_contract_migration_ports(").count(),
        1,
        "one witnessed production call owns the dormant-port bypass"
    );
    assert_eq!(
        without_whitespace(&production_source(crate_root().join("src/fixtures.rs")))
            .matches(".into_contract_migration_ports(")
            .count(),
        1,
        "the separate stopped-file fixture has exactly one private handoff"
    );
    assert!(
        production_source(crate_root().join("src/lib.rs"))
            .contains("#[cfg(feature = \"test-fixtures\")]\nmod fixtures;")
    );
    assert_eq!(
        sources.matches("into_contract_migration_ports(").count(),
        2,
        "the dormant-port bypass must remain one private constructor and one witnessed call"
    );

    let store = production_source(crate_root().join("src/store.rs"));
    assert!(store.contains("pub(crate) fn into_contract_migration_ports"));

    let migration = production_source(crate_root().join("src/migration_stage.rs"));
    assert!(migration.contains("pub fn resume("));
    assert!(migration.contains("RedbContractMigrationImmutableWitness"));
    assert!(migration.contains("store.into_contract_migration_ports()?"));
    assert!(
        migration.contains(
            "immutable_history_digest(&transaction, witness.v3_history)? != witness.digest"
        )
    );
    assert!(migration.contains("stage.immutable_history_digest = witness.digest"));
    assert!(migration.contains("stage.immutable_v3_history = witness.v3_history"));
    let prefix = production_source(crate_root().join("src/migration_stage_history.rs"));
    assert!(prefix.contains("validate_retained_history(transaction)"));
    assert!(prefix.contains(".validate_terminal_receipt(&receipt)"));
    for root in ["lineage", "anchor", "minimum_resume"] {
        assert!(prefix.contains(&format!("current.{root}() != expected.{root}()")));
    }
    assert!(migration.contains("validate_entity_index_structure(&stage.ports)?"));
}

#[test]
fn startup_session_holds_at_most_one_structural_read_transaction() {
    // ADR-0073: one read transaction for the structural pass only (savepoint pin).
    // It must be Option-wrapped and cleared when structural finishes; it must not
    // outlive the session.
    let startup = read(crate_root().join("src/startup.rs"));
    let scan_core = read(crate_root().join("src/startup/scan_core.rs"));
    let session = scan_core
        .split_once("pub(super) struct EvidenceScanCoreV1")
        .expect("startup session declaration")
        .1
        .split_once("\n}")
        .expect("startup session body")
        .0;
    assert_eq!(
        session.matches("ReadTransaction").count(),
        1,
        "session body must own at most one snapshot pin"
    );
    assert!(session.contains("validation_read: Option<ReadTransaction>"));
    assert!(!session.contains("transaction: ReadTransaction"));
    assert!(session.contains("durable_commit_epoch: O::Observation"));
    // The completed session drops the pin before its final continuity read.
    assert!(scan_core.contains("self.structural_finished = true"));
    assert!(
        startup.contains(
            "self.scan.historical_tables = None;\n        self.scan.validation_read = None"
        )
    );
    assert!(scan_core.contains("StructuralEvidencePage::ExactEnd"));
    assert!(scan_core.contains("fn open_snapshot_read(&self) -> Result<ReadTransaction"));
}

#[test]
// req: STO-030, REC-001
fn every_live_database_engine_commit_routes_through_the_epoch_boundary() {
    let source_dir = crate_root().join("src");
    for entry in fs::read_dir(&source_dir).expect("read source directory") {
        let path = entry.expect("source entry").path();
        if path.extension().is_none_or(|extension| extension != "rs")
            || path.file_name().is_some_and(|name| {
                name.to_string_lossy().ends_with("_tests.rs")
                    || name == "store.rs"
                    // Extracted store-owned graceful-close boundary; its sole
                    // final write commits through `SharedRedb::commit_durable`.
                    || name == "store_graceful_close.rs"
                    // Sole follower frame/ack owner, checked explicitly below.
                    || name == "store_follower.rs"
                    // Derived persistence under that same move-only owner.
                    || name == "store_follower_projection.rs"
                    // The extracted store-owned checkpoint is checked below:
                    // One begin, one sealed-footprint commit, no native bypass.
                    || name == "store_journal_checkpoint.rs"
                    // Closed private store-child control owner, checked below.
                    || name == "changelog_source_control_transaction.rs"
                    || name == "source_usage_history_apply.rs"
                    || name == "startup.rs"
                    || name == "fixtures.rs"
                    || name == "benchmark_support.rs"
                    // Checkpoint write uses SharedRedb::commit_durable (same epoch
                    // boundary as store migration helpers).
                    || name == "validated_prefix.rs"
            })
        {
            continue;
        }
        let compact = without_whitespace(&production_source(&path));
        assert!(
            !compact.contains(".database.begin_write("),
            "live database writes must enter through store/startup epoch boundaries: {}",
            path.display()
        );
    }

    let store = without_whitespace(&production_source(source_dir.join("store.rs")));
    let source_usage_commit = without_whitespace(&production_source(
        source_dir.join("store/source_usage_commit.rs"),
    ));
    assert_eq!(store.matches("transaction.commit()").count(), 0);
    assert_eq!(
        source_usage_commit.matches("transaction.commit()").count(),
        1
    );
    assert!(store.contains("fncommit_durable("));
    assert!(store.contains("self.commit_durable(transaction)?"));
    assert!(store.contains("shared.commit_durable(transaction)"));
    let unclassified_commit = store
        .split_once("pub(crate)fncommit_durable(")
        .expect("unclassified commit boundary")
        .1
        .split_once("pub(crate)fncommit_with_source_footprint(")
        .expect("sealed-footprint commit boundary")
        .0;
    assert!(unclassified_commit.contains(
        "self.commit_with_source_footprint(transaction,crate::source_continuation::SourceContinuationFootprint::unknown(),)"
    ));
    assert!(!unclassified_commit.contains("transaction.commit()"));
    let engine_commit = format!(
        "{}{source_usage_commit}",
        store
            .split_once("pub(crate)fncommit_with_source_footprint(")
            .unwrap()
            .1
            .split_once("fnbegin_operational_read(")
            .expect("common commit boundary end")
            .0
    );
    assert_eq!(engine_commit.matches("transaction.commit()").count(), 1);
    let classified_commit = engine_commit
        .split_once("pub(crate)fncommit_with_source_footprint_and_locator(")
        .expect("joint source and locator commit boundary")
        .1;
    for binding in [
        "generation.validate_database_incarnation(database,incarnation)?",
        "capability.bind_source(database,incarnation,registry)?",
    ] {
        assert!(
            classified_commit.find(binding).unwrap()
                < classified_commit.find("transaction.commit()").unwrap()
        );
    }
    assert!(classified_commit.contains("*slot=Some((stable_successor,capability))"));
    assert!(
        engine_commit
            .contains("if!footprint.is_append_only(){self.invalidate_source_continuation();}")
    );
    assert!(
        engine_commit
            .find("self.invalidate_source_continuation()")
            .unwrap()
            < engine_commit.find("transaction.commit()").unwrap()
    );
    assert!(engine_commit.contains("publication.checked_add(2)"));
    assert!(engine_commit.contains("current.checked_add(1)"));
    assert!(engine_commit.contains("self.fence_writes(None)"));
    // ADR-0399: the export ledger no longer installs a legacy table on open,
    // so it owns no write transaction at all.
    let export_ledger = without_whitespace(&production_source(
        source_dir.join("store_export_ledger.rs"),
    ));
    assert!(!export_ledger.contains("begin_write("));
    assert!(!export_ledger.contains("commit_durable("));
    assert!(!export_ledger.contains(".commit()"));
    assert!(!export_ledger.contains("RedbOperationalPorts"));
    let follower = without_whitespace(&production_source(source_dir.join("store_follower.rs")));
    assert_eq!(
        follower
            .matches("self.shared.database.begin_write()")
            .count(),
        2
    );
    assert_eq!(
        follower
            .matches("self.shared.commit_with_source_usage_footprint_and_locator(")
            .count(),
        1
    );
    assert_eq!(
        follower
            .matches("self.shared.commit_with_source_footprint_and_locator(")
            .count(),
        1
    );
    assert_eq!(
        follower.matches("LocatorCapability::try_complete(").count(),
        2
    );
    assert!(!follower.contains("commit_durable("));
    assert_eq!(follower.matches(".commit()").count(), 0);
    assert_eq!(
        follower
            .matches("set_durability(Durability::Immediate)")
            .count(),
        2
    );
    assert_eq!(
        follower.matches("shared.mutation_gate.acquire()?").count(),
        2
    );
    assert!(!follower.contains("RedbOperationalPorts"));
    assert!(!follower.contains("complete_graceful_close("));
    assert!(!follower.contains("allocate_one("));
    let projection_source = production_source(source_dir.join("store_follower_projection.rs"));
    let projection = without_whitespace(&projection_source);
    assert!(projection.contains("implRedbFollowerApplier{"));
    assert_eq!(
        projection
            .matches("self.shared.database.begin_write()")
            .count(),
        1
    );
    assert_eq!(
        projection
            .matches("self.shared.commit_with_source_footprint_and_locator(")
            .count(),
        1
    );
    assert!(!projection.contains("commit_durable("));
    let rebuild = compact_function(&projection_source, "rebuild_projection_commit");
    let fuse = rebuild.find("self.failed=true").unwrap();
    let lease = rebuild
        .find("self.shared.mutation_gate.acquire()?")
        .unwrap();
    let predecessor = rebuild
        .find("letpredecessor=self.shared.capture_checkpoint_root()?")
        .unwrap();
    let locator = rebuild
        .find("letlocator=predecessor.locator_capability().clone()")
        .unwrap();
    let begin_write = rebuild.find("self.shared.database.begin_write()").unwrap();
    assert!(fuse < lease && lease < predecessor && predecessor < locator && locator < begin_write);
    assert!(rebuild.contains("if!locator.is_pending(){locator.require_complete()?;}"));
    assert!(rebuild.contains("self.shared.commit_with_source_footprint_and_locator(write,crate::source_continuation::SourceContinuationFootprint::unknown(),locator,)?"));
    assert!(
        rebuild
            .find("self.shared.commit_with_source_footprint_and_locator(")
            .unwrap()
            < rebuild.find("self.failed=false").unwrap()
    );
    assert!(!rebuild.contains("LocatorCapability::try_complete"));
    assert!(!rebuild.contains("LocatorCapability::try_pending"));
    assert_eq!(
        projection
            .matches("shared.mutation_gate.acquire()?")
            .count(),
        1
    );
    assert_eq!(
        projection
            .matches("set_durability(Durability::Immediate)")
            .count(),
        1
    );
    assert_eq!(projection.matches(".commit()").count(), 0);
    assert!(!projection.contains("RedbOperationalPorts"));
    assert!(!projection.contains("allocate_one("));
    let replay = without_whitespace(&production_source(source_dir.join("projection_replay.rs")));
    assert!(!replay.contains("begin_write("));
    assert!(!replay.contains(".commit("));
    assert!(!replay.contains("commit_durable("));
    assert_eq!(replay.matches(".insert(").count(), 2);
    assert!(replay.contains("letmutrows=write.open_table(PROJECTION_STATE)"));
    assert!(replay.contains("write.open_table(PROJECTION_APPLIED).map_err(invalid)?.insert("));
    let recovery = without_whitespace(&production_source(
        source_dir.join("store_follower_recovery.rs"),
    ));
    assert!(!recovery.contains("pubapplier:"));
    assert!(!recovery.contains("Deref"));
    assert!(!recovery.contains("ChangelogFollowerApplyPortV3"));
    assert!(!recovery.contains("begin_write("));
    assert!(!recovery.contains("commit_durable("));
    assert!(!recovery.contains("RedbOperationalPorts"));
    assert!(recovery.contains("letshared=Arc::clone(&self.0.shared)"));
    assert!(recovery.contains("self.session.finish_bootstrap_catalog_preflight(end)?"));
    assert!(recovery.contains("RedbFollowerStore(RedbStore{shared:self.applier.shared"));
    // WP-978 (ADR-0399): the dormant V3 activation writer is deleted with
    // every catalog V1/V2 running path; no source may stage an activation.
    assert!(!source_dir.join("startup_v3_activation.rs").exists());
    assert!(!rust_sources().contains("stage_validated_at("));
    let checkpoint = without_whitespace(&production_source(
        source_dir.join("store_journal_checkpoint.rs"),
    ));
    assert_eq!(checkpoint.matches("self.database.begin_write()").count(), 1);
    assert_eq!(
        checkpoint
            .matches("self.commit_with_source_footprint_and_locator(transaction,footprint,locator_capability)?")
            .count(),
        1
    );
    assert_eq!(checkpoint.matches("transaction.commit()").count(), 0);
    assert!(checkpoint.contains("set_durability(Durability::Immediate)"));
    let control = without_whitespace(&production_source(
        source_dir.join("changelog_source_control_transaction.rs"),
    ));
    assert_eq!(
        control
            .matches("self.shared.database.begin_write()")
            .count(),
        1
    );
    assert_eq!(
        control
            .matches("shared.commit_with_source_footprint_and_locator(")
            .count(),
        1
    );
    assert!(control.contains("letpredecessor=self.barrier.root.locator_capability()"));
    assert!(control.contains("LocatorCapability::try_complete_from_source("));
    assert!(!control.contains("commit_durable("));
    assert_eq!(control.matches(".commit()").count(), 0);
    assert!(control.contains("set_durability(Durability::Immediate)"));
    assert!(control.contains("shared.mutation_gate.acquire()?"));
    assert!(control.contains("shared.fence_writes(None)"));
    let deferred = store
        .split_once("fnapply_unpublished(")
        .expect("closed deferred commit path")
        .1
        .split_once("fninvalidate_transient_indexes(")
        .expect("deferred commit path end")
        .0;
    assert_eq!(deferred.matches("transaction.commit()").count(), 0);
    assert!(deferred.contains("ifself.transaction.take().is_some()"));
    let maintenance = without_whitespace(&production_source(
        source_dir.join("store/maintenance_writer.rs"),
    ));
    assert!(maintenance.contains("fnsubmit_service_audit("));
    assert!(maintenance.contains("fnsubmit_retention_prune("));
    assert!(maintenance.contains("fnsubmit_maintenance("));
    assert_eq!(maintenance.matches(".commit()").count(), 0);
    assert!(!maintenance.contains("database.begin_write("));
    assert!(maintenance.contains("ifself.transaction.take().is_some()"));
    assert!(!store.contains("set_durability(Durability::None)"));

    let deferred_begin = store
        .split_once("implRedbDurabilityEpoch{")
        .expect("durability epoch implementation")
        .1
        .split_once("pub(crate)fnbegin_write(")
        .expect("deferred writer entry")
        .1
        .split_once("pub(crate)fnseal(")
        .expect("deferred writer entry end")
        .0;
    assert!(deferred_begin.contains("transaction:None"));
    assert!(!deferred_begin.contains("database.begin_write()"));

    let audit_begin = store
        .split_once("pub(crate)fnbegin_deferred_service_audit_write(")
        .expect("deferred service-audit writer entry")
        .1
        .split_once("pub(crate)fnacquire_indexed_read_lease(")
        .expect("deferred service-audit writer entry end")
        .0;
    assert!(audit_begin.contains("transaction:None"));
    assert!(!audit_begin.contains("database.begin_write()"));

    let startup = without_whitespace(&production_source(source_dir.join("startup.rs")));
    assert!(!startup.contains("transaction.commit()"));
    assert_eq!(startup.matches("commit_durable(transaction)?").count(), 0);
    // ADR-0399: the index-migration batch was startup's only sealed write;
    // startup now validates and refuses without committing anything itself.
    assert_eq!(startup.matches(".commit(&self.shared)").count(), 0);
    let receipt = without_whitespace(&production_source(source_dir.join("changelog_v3_write.rs")));
    let sealed_commit = receipt
        .split_once("pub(crate)fncommit(self,shared:&SharedRedb)")
        .expect("sealed receipt commit owner")
        .1
        .split_once("pub(crate)fncommit_for_test")
        .expect("test-only direct commit boundary")
        .0;
    assert_eq!(
        sealed_commit
            .matches("shared.commit_with_source_usage_footprint_and_locator(self.transaction,self.footprint,self.source_usage,capability,)?")
            .count(),
        2,
        "ordinary and explicitly preadmitted receipts use the same joint root fence"
    );
    assert!(sealed_commit.contains("generation.validate_source(&source)?"));
    assert!(sealed_commit.contains("LocatorSourceOrigin::Physical"));
    assert!(sealed_commit.contains("LocatorSourceOrigin::Drained"));
    assert!(!sealed_commit.contains("transaction.commit()"));
}

#[test]
// req: REP-003, REC-001, STO-012
fn captured_immediate_owner_keeps_one_transaction_and_no_raw_mutation_escape() {
    let source = without_whitespace(&production_source(
        crate_root().join("src/changelog_v3_write.rs"),
    ));
    let captured = source
        .split_once("implCapturedImmediateWrite{")
        .unwrap()
        .1
        .split_once("pub(crate)structPreparedHistoryAdvance")
        .unwrap()
        .0;
    assert_eq!(captured.matches("database.begin_write()").count(), 1);
    let finish = captured.split_once("pub(crate)fnfinish(").unwrap().1;
    assert!(!finish.contains("begin_write("));
    assert!(!finish.contains(".commit("));
    assert!(finish.contains(
        "PreparedImmediateReceipt{transaction:self.transaction,footprint,source_usage,locator_predecessor,}"
    ));
    assert!(finish.contains(".filter(|_|preserves_locator_membership(&mutations))"));
    assert!(finish.contains(".map(|history|(self.locator_origin,history))"));
    assert!(finish.contains("letmutations=self.capture.finish()?"));
    assert!(finish.contains("SourceContinuationFootprint::captured(history,&mutations,)"));
    assert!(!captured.contains("->&WriteTransaction"));
    assert!(!captured.contains("Result<WriteTransaction"));
    let store = without_whitespace(&production_source(crate_root().join("src/store.rs")));
    assert!(store.contains(
        "typeOperationalWriteTransaction=crate::changelog_v3_write::CapturedImmediateWrite;"
    ));
    let direct = store
        .split_once("pub(crate)fnbegin_attributed_write(")
        .unwrap()
        .1
        .split_once("pub(crate)fnbegin_write(")
        .unwrap()
        .0;
    assert_eq!(direct.matches("database.begin_write()").count(), 1);
    assert_eq!(
        direct
            .matches("letdirect_predecessor=self.shared.begin_composite_operational_read()?")
            .count(),
        1
    );
    let capture = direct.find("letdirect_predecessor=").unwrap();
    let take = direct
        .find("take_published_journal_suffix_locked(true)?")
        .unwrap();
    assert!(capture < take);
    assert!(take < direct.find("database.begin_write()").unwrap());
    assert!(direct.contains(
        "ownership:Some(RedbWriteOwnership::Direct{_lease:lease,predecessor:direct_predecessor,})"
    ));
    assert!(
        direct
            .find("apply_published_journal_suffix_with_limits(")
            .unwrap()
            < direct
                .find("OperationalWriteTransaction::from_checked_drain(")
                .unwrap()
    );
    // Reviewed for ADR-0418 decisions 1 and 9: no outbox or event-consumer
    // transition commits directly under Standard, so the bounded background
    // drain is gone. A direct write drains the whole published suffix with
    // the located scan, and Standard refuses a transition attribution before
    // it can take the writer gate.
    assert!(
        direct
            .replace(",)", ")")
            .contains("apply_published_journal_suffix_with_limits(&transaction,runtime,false)")
    );
    assert!(!direct.contains("bounded_background"));
    let refusal = direct
        .find(
            "ifself.shared.application_commit_profile==RedbCommitProfile::Standard&&matches!(source,riffdb_storage_api::ChangelogAttributionV3::OutboxTransition|riffdb_storage_api::ChangelogAttributionV3::EventConsumerTransition){returnErr(storage_error(StorageErrorKind::InvariantViolation));}",
        )
        .expect("Standard refuses a direct outbox or event-consumer transition");
    assert!(refusal < direct.find("self.shared.mutation_gate.acquire()?").unwrap());
    let commit = store
        .split_once("fncommit_with_observations(")
        .unwrap()
        .1
        .split_once("pub(crate)fnapply_unpublished(")
        .unwrap()
        .0;
    assert!(
        commit.find("transaction.finish()").unwrap()
            < commit
                .find("prepared.commit_with_locator(&self.shared,capability)")
                .unwrap()
    );
    assert!(commit.contains("prepared.commit_pending_metadata(&self.shared)"));
    assert!(
        commit
            .find("indexes.prepare_locator_delta(delta,locator_class)?")
            .unwrap()
            < commit.find("transaction.finish()").unwrap()
    );
    assert!(commit.contains("refresh_durable_read_frontier()"));
    assert!(commit.contains("finish_journal_checkpoint(runtime)"));
    assert!(commit.contains("state.install_locator_generation(generation)?"));
    assert!(commit.contains("state.apply_disposable_delta(delta)?"));
    let capture = without_whitespace(&production_source(
        crate_root().join("src/changelog_v3_capture.rs"),
    ));
    assert!(!capture.contains("DerefMutfor"));
    assert!(!capture.contains("pub(crate)fntable_mut("));
    assert!(capture.contains("self.capture.record("));
}

#[test]
fn operational_transaction_helpers_use_the_store_owned_transaction_type() {
    // Reviewed for ADR-0418: consumer.rs reads only the published composite
    // view, and its one write path, the Hardened direct transaction, moved to
    // consumer_view.rs beside the Standard journal frame.
    for module in [
        "application.rs",
        "administration.rs",
        "consumer_view.rs",
        "columnar_projection_control.rs",
        "migration_stage.rs",
    ] {
        let source = production_source(crate_root().join("src").join(module));
        assert!(
            source.contains("OperationalWriteTransaction"),
            "{module} must use the single store-owned transaction type"
        );
        assert!(
            !source.contains("redb::WriteTransaction"),
            "{module} must not pin operational helpers to the raw engine transaction"
        );
    }
}

#[test]
// req: REP-003, STO-012
fn direct_operation_owners_name_closed_changelog_attributions_before_admission() {
    for (module, expected) in [
        ("application.rs", "DirectApplicationOrServiceAuditGroup"),
        ("administration.rs", "CapabilityAdministration"),
        // Reviewed for ADR-0418: each transition's Hardened direct write
        // moved out of its repository module into its write module, which
        // also stages the Standard journal frame.
        ("consumer_view.rs", "EventConsumerTransition"),
        ("derived/outbox_write.rs", "OutboxTransition"),
        (
            "columnar_projection_control.rs",
            "ColumnarProjectionControl",
        ),
        (
            "application_installation.rs",
            "ApplicationInstallationCampaign",
        ),
        ("application_export.rs", "ApplicationExportOperation"),
        ("migration_stage.rs", "ContractMigrationCutover"),
    ] {
        let source = production_source(crate_root().join("src").join(module));
        assert!(
            source.contains("begin_attributed_write("),
            "{module} must name its operation before writer admission"
        );
        assert!(source.contains(&format!("ChangelogAttributionV3::{expected}")));
    }
}

#[test]
fn deferred_epoch_proves_one_private_frontier_before_durability() {
    let store = without_whitespace(&production_source(crate_root().join("src/store.rs")));
    let record = store
        .split_once("pub(crate)fnrecord_journal_mutations(")
        .expect("journal mutation fanout")
        .1
        .split_once("pub(crate)fntransaction(")
        .expect("journal mutation fanout end")
        .0;
    assert!(record.contains("formutationin&mutations{stage.apply(mutation)?;"));
    assert!(record.contains(".extend(mutations)"));

    let epoch = store
        .split_once("implRedbDurabilityEpoch{")
        .expect("durability epoch")
        .1;
    let equivalence = epoch
        .split_once("fnprivate_frontier_is_equivalent(&self)->bool{")
        .expect("frontier equivalence proof")
        .1
        .split_once("fnhas_unpublished_state(")
        .expect("frontier equivalence proof end")
        .0;
    for required in [
        "prior.checked_next()!=Some(batch.first_commit_sequence())",
        "command_count==self.command_count",
        "prior_last==self.last_sequence",
        "self.journal_mutation_groups==self.applied.len()",
        "Some(stage.mutation_count())",
    ] {
        assert!(equivalence.contains(required), "missing `{required}`");
    }
    let seal = epoch
        .split_once("pub(crate)fnseal(mutself)")
        .expect("epoch seal")
        .1
        .split_once("implDropforRedbDurabilityEpoch")
        .expect("epoch seal end")
        .0;
    assert!(seal.contains("if!self.private_frontier_is_equivalent(){"));
    assert!(seal.contains("self.shared.fence_writes(None);"));
}

#[test]
fn sealed_command_audit_evidence_is_confined_to_post_staging_application_commits() {
    let source_dir = crate_root().join("src");
    let application = without_whitespace(&production_source(source_dir.join("application.rs")));
    let stage = application
        .split_once("fnstage(self,mutrecords:AtomicCommandRecordSet,)")
        .expect("command stage typestate")
        .1
        .split_once("impl_candidate_chain!(RedbEmptyBatch)")
        .expect("command stage end")
        .0;
    let physical_insert = stage
        .find("apply_record_set(&mutcore,&records,encoded)?")
        .expect("complete graph physical insert");
    let sealed_evidence = stage
        .find("core.staged.push(records.into_staged_evidence())")
        .expect("sealed post-staging evidence");
    assert!(physical_insert < sealed_evidence);
    assert_eq!(
        application
            .matches("stage_command_service_audit_group_in_write(")
            .count(),
        2,
        "only direct and deferred successful command commits use sealed links"
    );

    let administration =
        without_whitespace(&production_source(source_dir.join("administration.rs")));
    let sealed_entry = administration
        .split_once("fnstage_command_service_audit_group_in_write(")
        .expect("sealed audit entry")
        .1
        .split_once("fnstage_service_audit_group_with_command_evidence(")
        .expect("sealed audit entry end")
        .0;
    assert!(!sealed_entry.contains("decode_commit_with_event_table"));
    assert!(!sealed_entry.contains("decode_provenance_record_v1"));

    let all_sources = without_whitespace(&rust_sources());
    assert_eq!(
        all_sources
            .matches("stage_command_service_audit_group_in_write(")
            .count(),
        3,
        "one definition and exactly two application call sites"
    );
}

#[test]
fn administration_writes_preserve_a_startup_proof_without_history_rescans() {
    let administration = without_whitespace(&production_source(
        crate_root().join("src/administration.rs"),
    ));
    let tail = administration
        .split_once("fnvalidate_administration_tail(")
        .expect("tail validator")
        .1
        .split_once("fnvalidate_administration_tail_readonly(")
        .expect("tail validator end")
        .0;
    assert!(tail.contains(".last()"));
    assert!(tail.contains("access.command_audit_record(expected_last)"));
    assert!(!tail.contains(".iter()"));

    let readonly_tail = administration
        .split_once("fnvalidate_administration_tail_readonly(")
        .expect("read-only tail validator")
        .1
        .split_once("fnvalidate_administration_stream_readonly(")
        .expect("read-only tail validator end")
        .0;
    assert!(readonly_tail.contains(".last()"));
    assert!(readonly_tail.contains("ports.indexed_command_audit(expected_last)"));
    assert!(!readonly_tail.contains(".iter()"));

    let full_read = administration
        .split_once("fnvalidate_administration_stream_readonly(")
        .expect("read validator")
        .1
        .split_once("fnallocate_sequences(")
        .expect("read validator end")
        .0;
    assert!(full_read.contains("read_administration_record_readonly(ports,transaction,current)"));
    assert!(full_read.contains("current.checked_next()"));

    let append = administration
        .split_once("implServiceAuditAppendRepositoryforRedbOperationalPorts")
        .expect("service audit repository")
        .1
        .split_once("fnprincipal_matches_observation(")
        .expect("service audit repository end")
        .0;
    assert!(append.contains("validate_administration_tail(&access)?"));
    assert!(!append.contains("validate_administration_table"));
}

#[test]
fn pipelined_writers_resolve_command_audits_from_the_unpublished_exact_index() {
    let source_dir = crate_root().join("src");
    let store = production_source(source_dir.join("store/transient_access.rs"));
    let lookup = compact_function(&store, "command_audit_record");
    // The old unpublished map is now represented by the captured private
    // predecessor and this writer's own unsealed deltas, never a process-wide
    // lookup that can move independently of the transaction's source.
    assert_eq!(
        lookup.matches("self.command_locator_generation()?").count(),
        1
    );
    assert!(lookup.contains("generation.capture_command_member("));
    assert!(lookup.contains("CommandDerivedIndexKindV1::AuditSequence"));
    assert!(lookup.contains("payload.resolve(|first|{self.read_command_value("));
    assert!(lookup.contains("fordeltainepoch.transient_deltas.iter().rev()"));
    assert!(lookup.contains("delta.command_audit_record(sequence)"));
    assert!(lookup.contains("found.replace(record).is_some()"));
    assert!(lookup.contains("StorageErrorKind::CorruptData"));
    assert!(!lookup.contains("unpublished_command_indexes"));
    assert!(!lookup.contains("transient_indexes"));

    let administration =
        without_whitespace(&production_source(source_dir.join("administration.rs")));
    let tail = administration
        .split_once("fnvalidate_administration_tail(")
        .expect("tail validator")
        .1
        .split_once("fncommand_audit_at_transaction_tail")
        .expect("tail fallback")
        .0;
    let exact = tail
        .find("access.command_audit_record(expected_last)?")
        .expect("exact captured-source audit lookup");
    let physical = tail
        .find(".read_command_value(JournalTable::Audit,key.as_slice())?")
        .expect("composite physical audit lookup");
    assert!(exact < physical);
}

#[test]
fn the_checkpoint_builder_fixture_reads_row_counts_and_counts_every_terminal_failure_once() {
    let source_dir = crate_root().join("src");
    let checkpoint = without_whitespace(&production_source(source_dir.join("validated_prefix.rs")));
    // The write path selects the metadata-derived counts; nothing in it selects
    // the reference walk, whose only production role is the guarded fallback.
    let write = checkpoint
        .split_once("fnwrite_validated_prefix_checkpoint(")
        .expect("checkpoint write")
        .1
        .split_once("fnbuild_checkpoint_from_snapshot(")
        .expect("checkpoint write end")
        .0;
    assert!(write.contains("CheckpointCountSource::DurableLengths{"));
    assert!(!write.contains("CheckpointCountSource::Walked"));
    // Every count class must be derivable without a pass: the derivation reads
    // table row counts and the census only.
    let derived = checkpoint
        .split_once("fncounts_from_durable_lengths(")
        .expect("count derivation")
        .1
        .split_once("fnevent_keyed_table_ends_at_or_below(")
        .expect("count derivation end")
        .0;
    assert!(!derived.contains(".iter()"));
    assert_eq!(derived.matches("table_row_count(transaction,").count(), 8);
    assert!(derived.contains("checked_sub(execution_failed_rows)"));

    // One writer of a terminal ExecutionFailed row, and it commits through the
    // one path that censuses it. A second uncounted writer would drift the
    // derived idempotency count and make the NEXT open refuse.
    let application = without_whitespace(&production_source(source_dir.join("application.rs")));
    assert_eq!(
        application
            .matches("encode_execution_failed_v1(&terminal)")
            .count(),
        1
    );
    assert_eq!(application.matches("commit_execution_failure()").count(), 1);
    let store = without_whitespace(&production_source(source_dir.join("store.rs")));
    assert_eq!(
        store
            .matches("note_terminal_execution_failure_row()")
            .count(),
        1
    );
    // The census is seeded exactly where the checkpoint write gate opens, so a
    // checkpoint can never be built from an unseeded census.
    let startup = without_whitespace(&production_source(source_dir.join("startup.rs")));
    assert!(startup.contains(
        "seed_terminal_execution_failure_rows(self.scan.terminal_execution_failure_rows,);\
         self.scan.shared.set_startup_validation_clean(true);"
    ));
}

#[test]
fn an_exact_current_checkpoint_returns_before_opening_a_write_transaction() {
    let source_dir = crate_root().join("src");
    let checkpoint = without_whitespace(&production_source(source_dir.join("validated_prefix.rs")));
    let write = checkpoint
        .split_once("fnwrite_validated_prefix_checkpoint(")
        .expect("checkpoint write")
        .1
        .split_once("///ReturnstrueonlywhenthealreadyvalidatedV2proof")
        .expect("checkpoint write end")
        .0;
    let exact = write
        .find("exact_current_checkpoint_exists(")
        .expect("exact-current decision");
    assert!(write[..exact].contains("purpose==CheckpointPurpose::TestFixture&&"));
    let early_return = write[exact..]
        .find("returnOk(())")
        .map(|offset| exact + offset)
        .expect("exact-current early return");
    assert!(exact < early_return);
    // Both mutually exclusive owners must remain after the exact no-op: the
    // V3 sealed owner opens its one transaction, or the inactive raw lane does.
    for begin in [
        "PreparedImmediateReceipt::apply(",
        "shared.database.begin_write()",
    ] {
        let begin_write = write.find(begin).expect("checkpoint write transaction");
        let commit_hook = write[begin_write..]
            .find("shared.before_test_commit(RedbTestOperation::ValidatedPrefixCheckpoint)")
            .map(|offset| begin_write + offset)
            .expect("this lane's checkpoint commit hook");
        assert!(early_return < begin_write);
        assert!(begin_write < commit_hook);
    }
}

#[test]
// req: REP-003, REC-001, STO-012
fn v3_prefix_checkpoint_plans_from_its_builder_pin_and_uses_one_sealed_commit() {
    let source = without_whitespace(&production_source(
        crate_root().join("src/validated_prefix.rs"),
    ));
    let writer = source
        .split_once("pub(crate)fnwrite_validated_prefix_checkpoint(")
        .unwrap()
        .1
        .split_once("fnexact_current_checkpoint_exists(")
        .unwrap()
        .0;
    assert!(
        writer
            .find("build_checkpoint_from_snapshot_with_completion(&transaction")
            .unwrap()
            < writer
                .find(
                    "plan_checkpoint_receipt_with_completion(&transaction,&checkpoint,completion)"
                )
                .unwrap()
    );
    assert!(
        writer
            .find("plan_checkpoint_receipt_with_completion(&transaction,&checkpoint,completion)")
            .unwrap()
            < writer.find("drop(transaction)").unwrap()
    );
    let active = writer
        .split_once("ifv3{ifletSome(receipt)=receipt{")
        .unwrap()
        .1
        .split_once("letencoded=")
        .unwrap()
        .0;
    assert_eq!(
        active.matches("PreparedImmediateReceipt::apply(").count(),
        1
    );
    assert!(active.contains("RedbCommitProfile::Hardened"));
    assert_eq!(active.matches("prepared.commit(shared)").count(), 1);
    assert!(!active.contains("begin_write("));
    assert!(active.contains("before_test_commit(RedbTestOperation::ValidatedPrefixCheckpoint)"));
    assert!(active.contains("after_test_commit(RedbTestOperation::ValidatedPrefixCheckpoint)"));
    assert!(active.contains("returnOk(())"));
    let owner = without_whitespace(&production_source(
        crate_root().join("src/changelog_v3_write.rs"),
    ));
    let apply = owner
        .split_once("implPreparedImmediateReceipt{")
        .unwrap()
        .1
        .split_once("pub(crate)fncommit(")
        .unwrap()
        .0;
    assert_eq!(apply.matches("database.begin_write()").count(), 1);
    assert!(
        apply
            .find("check_predecessor(&transaction,mutation)")
            .unwrap()
            < apply.find("apply_mutation(&transaction,mutation)").unwrap()
    );
    assert!(!apply.contains(".commit("));
}

#[test]
fn validated_prefix_entity_heads_are_anchored_at_s_and_advanced_through_the_suffix() {
    let source_dir = crate_root().join("src");
    let checkpoint = without_whitespace(&production_source(source_dir.join("validated_prefix.rs")));
    let write = checkpoint
        .split_once("fnwrite_validated_prefix_checkpoint(")
        .expect("checkpoint write")
        .1
        .split_once("fnbuild_checkpoint_from_snapshot(")
        .expect("checkpoint write end")
        .0;
    let snapshot = write
        .find("replace_checkpoint_entity_heads(&write,&checkpoint)?")
        .expect("atomic checkpoint-head snapshot");
    let publish = write
        .find("meta.insert(META_VALIDATED_PREFIX_CHECKPOINT")
        .expect("checkpoint publication");
    assert!(
        snapshot < publish,
        "head snapshot must precede meta publication"
    );

    let load = checkpoint
        .split_once("fnload_active_checkpoint(")
        .expect("checkpoint load")
        .1
        .split_once("fnsample_window_starts(")
        .expect("checkpoint load end")
        .0;
    assert!(load.contains("load_checkpoint_entity_heads(transaction,&checkpoint_v2)?"));
    assert!(
        !load.contains("entity_transition_proof(transaction)"),
        "an at-S checkpoint must never be compared directly with current heads"
    );

    let startup = without_whitespace(&production_source(source_dir.join("startup.rs")));
    let chains = startup
        .split_once("structEntityChainBuilder{")
        .expect("entity chain builder")
        .1
        .split_once("fnapply_entity_transitions_to_startup_chains(")
        .expect("entity chain builder end")
        .0;
    assert!(chains.contains("transition_heads.insert(target,head)"));
    assert!(chains.contains("Excluded(lower)"));
    // ADR-0287: the single COMMITS pass feeds the chains only rows after S.
    let single = startup
        .split_once("fnsingle_commit_pass(")
        .expect("single commit pass")
        .1;
    assert!(single.contains("builder.lower_bound().is_none_or(|lower|key>lower)"));
}

#[test]
fn live_migration_preflight_reads_the_published_overlay_not_the_checkpoint_alone() {
    // ADR-0104 section 2: every operational scan and point read of a table
    // named by `JournalTable` captures one published checkpoint-plus-overlay
    // view. `RedbReadAccess` still derefs to the checkpoint root, so opening
    // `ENTITIES` or `IDEMPOTENCY_PENDING` on a read access reads the
    // checkpoint alone and silently omits every transition that is durable in
    // the journal suffix but not yet checkpointed.
    //
    // Contract-migration preflight is the fail-closed gate over predecessor
    // rows. Reading it from the checkpoint alone lets a migration be admitted
    // against rows it never inspected, which is corruption acceptance rather
    // than a stale read. ADR-0104 section 1 routes every standard-profile
    // command, including an idle singleton, through that suffix, so the
    // omission is the ordinary case and not a rare race.
    let migration_stage = without_whitespace(&production_source(
        crate_root().join("src/migration_stage.rs"),
    ));

    let scan = migration_stage
        .split_once("fnscan_rows(")
        .expect("preflight row scan")
        .1
        .split_once("fntarget_exists(")
        .expect("preflight row scan end")
        .0;
    assert!(scan.contains("ports.begin_composite_read()"));
    assert!(scan.contains("read_range_to(JournalTable::Entities,"));
    assert!(
        !scan.contains("open_table(ENTITIES)"),
        "a checkpoint-only entity scan cannot refuse an invalid predecessor that is still journal-suffix durable"
    );

    let exists = migration_stage
        .split_once("fntarget_exists(")
        .expect("preflight target probe")
        .1
        .split_once("fnhas_pending_admissions(")
        .expect("preflight target probe end")
        .0;
    assert!(exists.contains("ports.begin_composite_read()"));
    assert!(exists.contains("read_value(JournalTable::Entities,"));
    assert!(!exists.contains("open_table(ENTITIES)"));

    let admissions = migration_stage
        .split_once("fnhas_pending_admissions(")
        .expect("preflight admission probe")
        .1
        .split_once("fnread_active(")
        .expect("preflight admission probe end")
        .0;
    assert!(admissions.contains("ports.begin_composite_read()"));
    assert!(admissions.contains("read_range_to(JournalTable::IdempotencyPending,"));
    assert!(
        !admissions.contains("open_table(IDEMPOTENCY_PENDING)"),
        "an unresolved admission that is only journal-suffix durable must still hold the migration closed"
    );

    // The open-ended overlay merge these reads depend on must keep merging the
    // overlay when the upper bound is absent; a checkpoint-only fallback there
    // would reintroduce the same omission one level down.
    let store = without_whitespace(&production_source(crate_root().join("src/store.rs")));
    let range = store
        .split_once("pub(crate)fnread_range_to(")
        .expect("open-ended overlay range")
        .1
        .split_once("pub(crate)fnapplication_frontier(")
        .expect("open-ended overlay range end")
        .0;
    assert!(range.contains("Self::Composite(view)=self"));
    assert!(range.contains("merge_bounded(table.composite(),start_inclusive,end_exclusive,"));
}

#[test]
// req: REP-003, REC-001
fn legacy_changelog_emitters_have_no_production_exports() {
    let exports = production_source(crate_root().join("src/lib.rs"));
    let production = production_source(crate_root().join("src/changelog.rs"));
    for name in [
        "start_changelog_emitter",
        "RedbChangelogEmitter",
        "derive_frame",
    ] {
        assert!(
            !exports.contains(name),
            "legacy emitter must not be a production export: {name}"
        );
        assert!(
            !production.contains(name),
            "legacy framing belongs only to compatibility tests: {name}"
        );
    }
    assert!(production.contains("changelog_receipts_v3"));
}

#[test]
// req: REP-003, REC-001, PERF-007, STO-012
fn source_controls_are_crate_private_closed_barrier_owners_without_application_exports() {
    let source = production_source(crate_root().join("src/store_changelog_source_control.rs"));
    let transaction =
        production_source(crate_root().join("src/changelog_source_control_transaction.rs"));
    let pruning = production_source(crate_root().join("src/changelog_source_control_retention.rs"));
    let attachment = production_source(crate_root().join("src/changelog_bootstrap_attachment.rs"));
    let exports = production_source(crate_root().join("src/lib.rs"));
    assert!(source.contains("pub(crate) struct ReplicationSourceControl"));
    assert!(!exports.contains("ReplicationSourceControl"));
    for name in [
        "replication_source_control",
        "register",
        "advance_acknowledgement",
        "reclaim_history",
    ] {
        assert!(source.contains(&format!("pub(crate) fn {name}(")));
        assert!(!source.contains(&format!("pub fn {name}(")));
    }
    for check in [
        "previous.durable_epoch >= current.durable_epoch",
        "previous.publication == current.publication",
        "Kind::Bootstrap",
        "let (observation, root, qualification) = write.commit_reclamation()?",
        "self.observed = Some(observation)",
        "walk.rebase_own_deletion(root, qualification)",
    ] {
        assert!(source.contains(check));
    }
    for owner in [
        "mutation_gate.acquire()",
        "checkpoint_published_journal_suffix_for_barrier()",
        "shared.commit_with_source_footprint_and_locator(",
        "refresh_durable_read_frontier()",
        "validate_retained_history_for_write",
        "CleanCloseState::Clean(_)",
    ] {
        assert!(transaction.contains(owner));
    }
    let commit = compact_function(&transaction, "commit_published");
    assert!(commit.contains("letpredecessor=self.barrier.root.locator_capability()"));
    assert!(commit.contains("ifpredecessor.is_pending()"));
    assert!(commit.contains("LocatorCapability::try_pending("));
    assert!(commit.contains("LocatorCapability::try_complete_from_source("));
    assert!(
        commit
            .find("LocatorCapability::try_complete_from_source(")
            .unwrap()
            < commit
                .find("shared.commit_with_source_footprint_and_locator(")
                .unwrap()
    );
    assert!(pruning.contains("MAX_RECLAIMED_RECEIPTS: u64 = 256"));
    assert!(pruning.contains("maximum.min(hold.fence().sequence().get())"));
    assert!(!pruning.contains("CapturedImmediateWrite"));
    assert!(!pruning.contains("open_table(ENTITIES)"));
    assert!(!source.contains("fn remove"));
    assert!(attachment.contains("pub(crate) fn attach_bootstrap("));
    assert!(!attachment.contains("pub fn attach_bootstrap("));
    assert!(!attachment.contains("fn remove"));
    assert!(!attachment.contains("CapturedImmediateWrite"));
    assert!(!attachment.contains("open_table(ENTITIES)"));
}

#[test]
// req: REP-003, REC-001
fn the_changelog_emitter_can_only_read_published_durable_snapshots() {
    // ADR-0100 §2 made structural. The emitter derives frames from published
    // durable state only; this pin proves the module has no other way to read.
    // The `RedbPublishedSnapshot` adapter at the top of the file is the single
    // bridge, and it is constructed only at a publication site.
    let emitter = production_source(crate_root().join("src/changelog.rs"));
    let adapter = emitter
        .split_once("impl PublishedDurableSnapshot for RedbPublishedSnapshot")
        .expect("the published-snapshot adapter opens the module")
        .1;
    let compatibility = std::fs::read_to_string(
        crate_root().join("../../tests/storage_recovery/changelog_compatibility.rs"),
    )
    .expect("the retained legacy compatibility emitter");
    assert!(compatibility.contains("#![cfg(test)]"));
    let derivation = compatibility
        .split_once("enum EmitterMessage")
        .expect("legacy derivation begins after the canonical test codec imports")
        .1;

    for forbidden in [
        // Writer-private state and the roots that carry it.
        "private_composite_frontier",
        "unpublished_command_indexes",
        "durable_read_frontier",
        "composite_publication",
        "SharedRedb",
        "RedbDurabilityEpoch",
        "RedbWriteAccess",
        // Any way to open a read of its own, rather than being handed one.
        "begin_read",
        "begin_write",
        "begin_operational_read",
        "begin_composite_operational_read",
        "open_table",
        "ReadTransaction",
        // Journal bytes and composite-overlay internals are not a wire format
        // (ADR-0101 §6, ADR-0104 §8).
        "JournalFrame",
        "EncodedJournalFrame",
        "encoded_frame_bytes",
        "CompositeMutationV1",
        "FrozenCompositeOverlay",
        "RedbCompositeReadView",
        "overlay(",
    ] {
        assert!(
            !adapter.contains(forbidden),
            "the production snapshot adapter must not reach `{forbidden}`"
        );
        assert!(
            !derivation.contains(forbidden),
            "the changelog derivation must not reach `{forbidden}`"
        );
    }

    // The gate is present and fails closed on anything but the exact frontier.
    assert!(derivation.contains("fn assert_snapshot_is_the_published_frontier"));
    assert!(derivation.contains("ChangelogResyncReasonV1::UnpublishedStateVisible"));
    assert!(derivation.contains("fn derive_frame"));

    // Every publication site hands over the snapshot it just installed, after
    // the swap, and no site hands over a writer-private root.
    let store = production_source(crate_root().join("src/store.rs"));
    assert_eq!(
        store.matches("observe_changelog_publication(").count(),
        4,
        "one definition plus exactly three publication sites"
    );
    let observer = store
        .split_once("fn observe_changelog_publication")
        .expect("the publication observer helper")
        .1
        .split_once("\n    }")
        .expect("observer helper end")
        .0;
    assert!(observer.contains("RedbPublishedSnapshot::new"));
    assert!(!observer.contains("private_composite_frontier"));
    for site in ["fn publish_direct", "fn publish_fenced"] {
        let body = store.split(site).nth(1).expect("publication site");
        assert!(
            !body
                .split("observe_changelog_publication")
                .next()
                .expect("prefix before the observation")
                .contains("private_composite_frontier"),
            "{site} must never hand a writer-private root to the observer"
        );
    }
}

#[test]
// req: REP-003, REC-001, STO-012
fn v3_restore_reset_uses_original_hardened_transaction_and_catalogued_local_state() {
    let backup = production_source(crate_root().join("src/backup.rs"));
    let stamp = backup
        .split_once("pub fn stamp_history_incarnation(")
        .unwrap()
        .1
        .split_once("pub(crate) fn stamp_retention_watermark(")
        .unwrap()
        .0;
    assert_eq!(stamp.matches("begin_write(").count(), 1);
    assert_eq!(stamp.matches("transaction.commit()").count(), 1);
    assert!(!stamp.contains("begin_read("));
    assert!(stamp.contains("set_two_phase_commit(true)"));
    assert!(stamp.contains("Durability::Immediate"));
    assert!(
        stamp.find("PreparedRestoreAnchor::prepare").unwrap()
            < stamp.find("if current == Some(incarnation)").unwrap()
    );
    assert!(
        stamp.find("PreparedRestoreAnchor::prepare").unwrap() < stamp.find("meta.insert(").unwrap()
    );
    assert!(
        stamp.find("anchor.stage(&transaction)").unwrap()
            < stamp.find("transaction.commit()").unwrap()
    );
    let reset = production_source(crate_root().join("src/backup_v3.rs"));
    for forbidden in ["begin_read(", "begin_write(", ".commit(", "Database::open"] {
        assert!(!reset.contains(forbidden));
    }
    assert!(reset.contains("validate_retained_history_for_write(transaction)"));
    assert!(reset.contains("delete_table(HISTORY)"));
    assert!(reset.contains("delete_table(SOURCE_HOLDS)"));
    assert_eq!(reset.matches("delete_table(").count(), 2);
    assert!(reset.contains("ReplicationTransferV1::SourceOnly"));
    // WP-978 (ADR-0399): only the catalog V3 reset remains; its RestoreAnchor
    // receipt is the native inheritance recipe's, and any other catalog is
    // refused before a receipt is formed.
    assert!(reset.contains("recipe::restore_anchor_receipt(&fact,"));
    assert!(!reset.contains("ChangelogAttributionV3::RestoreAnchor"));
    let inheritance =
        production_source(crate_root().join("src/native_source_fresh/inheritance.rs"));
    assert_eq!(
        inheritance
            .matches("ChangelogAttributionV3::RestoreAnchor")
            .count(),
        1
    );
}

#[test]
// req: REP-003, PERF-007, REC-001
fn v3_receipt_cursor_has_no_writer_or_journal_io_capability() {
    let source = production_source(crate_root().join("src/changelog_v3_cursor.rs"));
    for forbidden in [
        "SharedRedb",
        "begin_read(",
        "begin_write(",
        "mutation_gate",
        "journal_runtime",
        "JournalLane",
        "std::fs",
        "std::net",
        "commit_durable(",
    ] {
        assert!(
            !source.contains(forbidden),
            "published receipt cursor reaches {forbidden}"
        );
    }
    assert!(source.contains("root: crate::checkpoint_root::CheckpointRootOwner"));
    assert!(source.contains("mutations: SharedSourceMutations"));
    assert!(source.contains("struct SharedSourceMutations(SourceStrong<SourceMutationsHandle>)"));
    assert!(source.contains("rows: ChargedLocatorAllocation<SourceMutations>"));
    assert!(source.contains("impl AsRef<[CompositeMutationV1]> for SharedSourceMutations"));
    assert!(!source.contains("Arc<[CompositeMutationV1]>"));
    let weak = without_whitespace(&source)
        .split_once("structWeakSourceMutations{")
        .unwrap()
        .1
        .split_once('}')
        .unwrap()
        .0
        .to_owned();
    assert_eq!(
        weak,
        "weak:Weak<SourceMutationsHandle>,control:SourceControl,"
    );
    assert!(source.contains("MAX_JOURNAL_SUFFIX_TRANSITIONS"));
    assert!(source.contains("MAX_JOURNAL_SUFFIX_BYTES"));
    assert!(source.contains("node.into_value()"));
    assert!(!source.contains("Arc::try_unwrap(node)"));
    let store = format!(
        "{}\n{}",
        production_source(crate_root().join("src/store.rs")),
        production_source(crate_root().join("src/store/maintenance_writer.rs")),
    );
    assert_eq!(store.matches("append_changelog_source(").count(), 2);
    assert_eq!(
        store
            .matches(
                "let checkpoint_mutations = crate::changelog_v3_cursor::SourceMutations::try_new("
            )
            .count(),
        2
    );
    let store = without_whitespace(&store);
    assert_eq!(store.matches("checkpoint_mutations.clone(),").count(), 2);
    assert_eq!(store.matches("mutations:checkpoint_mutations,").count(), 2);
    assert!(store.contains("mutations:crate::changelog_v3_cursor::SharedSourceMutations"));
}

#[test]
// req: REP-003, PERF-007
fn v3_authority_state_cursor_keeps_only_the_catalog_and_immutable_publication_pin() {
    let source = production_source(crate_root().join("src/changelog_v3_state.rs"));
    for forbidden in [
        "SharedRedb",
        "begin_read(",
        "begin_write(",
        "mutation_gate",
        "journal_runtime",
        "JournalLane",
        "std::fs",
        "std::net",
        "commit_durable(",
    ] {
        assert!(
            !source.contains(forbidden),
            "authority state cursor reaches {forbidden}"
        );
    }
    assert!(source.contains("crate::catalog_dispatch::namespaces(catalog)"));
    assert!(source.contains("root: crate::checkpoint_root::CheckpointRootOwner"));
    assert!(
        source.contains("view: Option<riffdb_types::OwnedCapacitySharedV1<RedbCompositeReadView>>")
    );
    assert!(source.contains("MAX_COMPOSITE_OVERLAY_TRANSITIONS"));
    assert!(source.contains("Class::ReplicatedAuthoritative"));
    assert!(source.contains("EndNamespace"));
    assert!(source.contains("failure: Option<ChangelogCursorErrorV3>"));
}

#[test]
// req: REP-003, REC-001, STO-012
fn watermark_receipt_validates_before_noop_and_seals_the_original_hardened_transaction() {
    let backup = production_source(crate_root().join("src/backup.rs"));
    let stamp = backup
        .split_once("pub(crate) fn stamp_retention_watermark(")
        .unwrap()
        .1
        .split_once("pub(crate) fn apply_restored_retention_watermark(")
        .unwrap()
        .0;
    assert_eq!(stamp.matches("begin_write(").count(), 1);
    assert_eq!(stamp.matches("transaction.commit()").count(), 1);
    assert!(!stamp.contains("begin_read("));
    assert!(stamp.contains("set_two_phase_commit(true)"));
    assert!(stamp.contains("Durability::Immediate"));
    assert!(
        stamp.find("watermark_history(&transaction)").unwrap()
            < stamp.find("transaction.abort()").unwrap()
    );
    assert!(
        stamp
            .find("prepare_watermark_receipt(&transaction")
            .unwrap()
            < stamp.find("meta.insert(").unwrap()
    );
    assert!(
        stamp.find("receipt.stage(&transaction)").unwrap()
            < stamp.find("transaction.commit()").unwrap()
    );
    let helper = production_source(crate_root().join("src/backup_v3.rs"));
    let watermark = helper
        .split_once("pub(super) fn watermark_history(")
        .unwrap()
        .1;
    for forbidden in [
        "begin_read(",
        "begin_write(",
        ".commit(",
        "Database::open",
        "delete_table(",
    ] {
        assert!(!watermark.contains(forbidden));
    }
    assert!(watermark.contains("validate_retained_history_for_write(transaction)"));
    assert!(watermark.contains("AuthoritativeMutationV3::replace("));
    assert!(watermark.contains("ChangelogAttributionV3::RetentionPrune"));
}

#[test]
fn offline_retention_mutations_require_the_journal_rebase_witness() {
    let retention = without_whitespace(&production_source(crate_root().join("src/retention.rs")));
    assert_eq!(
        retention.matches("prepare_offline_retention()?").count(),
        4,
        "hold add/remove, projection administration, and prune each require the internal witness"
    );
    // Reviewed for ADR-0418 decision 1: status reads the recovered
    // checkpoint-plus-suffix authority, because outbox and event-consumer
    // transitions are journal frames the engine alone can omit, and it
    // writes nothing: the engine and sidecar open over copy-on-write views
    // and the journal replays into the view without changing any file.
    let status = retention
        .split_once("pubfnstatus(")
        .expect("offline status")
        .1
        .split_once("pubfnadd_hold(")
        .expect("offline status end")
        .0;
    assert!(status.contains("let(engine,_history,_custody)=self.recovered_view()?;"));
    assert!(status.contains("store_identity_probe::open_engine_view_bounded("));
    assert!(status.contains("journal::view_journal_path_with_media("));
    assert!(status.contains("view_derived_sidecar(&self.database_path)?"));
    for forbidden in [
        "RedbStore::open",
        "redb::Database::open",
        "=Database::open(",
        "prepare_offline_retention",
        "begin_durable_write(",
        "begin_write(",
    ] {
        assert!(
            !status.contains(forbidden),
            "offline status must write nothing: {forbidden}"
        );
    }
    let prune = retention
        .split_once("pubfnprune_to(")
        .expect("offline prune implementation")
        .1
        .split_once("fnbefore_commit(")
        .expect("offline prune end")
        .0;
    let prepare = prune
        .find("prepare_offline_retention()?")
        .expect("prune preparation");
    let first_write = prune
        .find("begin_durable_write(database)?")
        .expect("checkpoint deletion write");
    assert!(
        prepare < first_write,
        "the journal witness must exist before checkpoint deletion or any prune write"
    );
    assert!(
        !prune.contains("Database::open(&self.database_path)"),
        "prune must not bypass ordinary journal recovery with a direct redb open"
    );
}

#[test]
// req: REP-003, REC-001, STO-012
fn v3_prune_captures_both_original_transactions_and_streams_the_same_tombstone_pin() {
    let retention = without_whitespace(&production_source(crate_root().join("src/retention.rs")));
    let prune = retention
        .split_once("pubfnprune_to(")
        .unwrap()
        .1
        .split_once("fnbefore_commit(")
        .unwrap()
        .0;
    assert_eq!(prune.matches("begin_durable_write(database)?").count(), 2);
    assert_eq!(prune.matches("WriteTransaction::from_drained(").count(), 2);
    assert_eq!(
        prune
            .matches("ChangelogAttributionV3::RetentionPrune")
            .count(),
        2
    );
    assert_eq!(prune.matches("letwrite=write.finish()?").count(), 2);
    assert_eq!(prune.matches("write.commit(&store.shared)?").count(), 2);
    assert!(!prune.contains("commit_durable("));
    let digest = retention
        .split_once("fndigest_and_count_range(")
        .unwrap()
        .1
        .split_once("enumTombstoneSink")
        .unwrap()
        .0;
    assert_eq!(
        digest
            .matches("walk_tombstone_preimage(write,first,last,")
            .count(),
        2
    );
    assert!(digest.contains("ContentHasher::new(HashDomain::Schema,length)"));
    assert!(!digest.contains("Vec::new()"));
    assert!(!digest.contains("begin_read("));
    assert!(!digest.contains("begin_write("));
    let plans = retention
        .split_once("fnrewrite_pruned_command_segments(")
        .unwrap()
        .1
        .split_once("pub(crate)fnverify_tombstone_chain(")
        .unwrap()
        .0;
    assert_eq!(
        plans.matches("RetainedPrunePlanBudget::default()").count(),
        2
    );
    assert_eq!(plans.matches("budget.charge(").count(), 5);
}

#[test]
// req: REP-003, REC-001, STO-012
fn offline_hold_receipts_seal_the_original_prepared_transaction_once() {
    let retention = without_whitespace(&production_source(crate_root().join("src/retention.rs")));
    for (start, end) in [
        ("pubfnadd_hold(", "pubfnremove_hold("),
        ("pubfnremove_hold(", "pubfndetach_projection("),
        ("fnadminister_projection_hold(", "pubfnprune_to("),
    ] {
        let body = retention
            .split_once(start)
            .unwrap()
            .1
            .split_once(end)
            .unwrap()
            .0;
        let prepare = body.find("prepare_offline_retention()?").unwrap();
        let begin = body
            .find("OperationalWriteTransaction::from_drained(")
            .unwrap();
        let mutation = body.find("write.open_table(META)").unwrap();
        let before = body
            .find("self.before_commit(RedbTestOperation::RetentionHold)?")
            .unwrap();
        let commit = body.find("write.finish()?.commit(&store.shared)?").unwrap();
        let after = body
            .find("self.after_commit(RedbTestOperation::RetentionHold)")
            .unwrap();
        assert!(
            prepare < begin
                && begin < mutation
                && mutation < before
                && before < commit
                && commit < after
        );
        assert_eq!(body.matches("begin_durable_write(").count(), 1);
        assert_eq!(body.matches(".commit(").count(), 1);
        assert!(!body.contains("commit_durable(write)"));
        assert!(body.contains("ChangelogAttributionV3::RetentionHold"));
    }
    let store = without_whitespace(&production_source(crate_root().join("src/store.rs")));
    let prepare = store
        .split_once("pub(crate)fnprepare_offline_retention(")
        .unwrap()
        .1
        .split_once("pub(crate)fninto_contract_migration_ports(")
        .unwrap()
        .0;
    assert!(prepare.contains("validate_retained_history(&transaction)"));
    assert!(!prepare.contains("begin_write("));
}

#[test]
fn entity_cache_preserves_exact_observed_bytes_for_journal_before_images() {
    let source = production_source(crate_root().join("src/application.rs"));
    assert!(source.contains("entity_observation_bytes: BTreeMap<EntityTarget, Option<Vec<u8>>>"));
    assert!(source.contains(
        "let (observation, encoded) = entity_observation_from_access(&core.access, target)?;"
    ));
    assert!(
        source.contains(".entity_observation_bytes\n        .insert(target.clone(), encoded);")
    );
    assert!(source.contains("let proven_current = observation_bytes\n            .get(target)"));
    assert!(source.contains("observation_bytes.insert(target.clone(), next_bytes);"));
    assert!(
        !source.contains("encode_entity_record_v1(record).map_err(codec_error)?"),
        "the before-image must remain the exact bytes observed from storage, including legacy envelopes"
    );
}

#[test]
fn proof_skipping_is_confined_to_typed_redb_command_staging() {
    let application = production_source(crate_root().join("src/application.rs"));
    let composite = production_source(crate_root().join("src/composite_view.rs"));
    let store = production_source(crate_root().join("src/store.rs"));
    assert!(application.contains("put_proven_command_value"));
    assert!(application.contains("delete_proven_command_value"));
    assert!(composite.contains("apply_with_proven_current"));
    assert!(store.contains("apply_with_proven_current"));

    for relative in ["src/recovery.rs", "src/startup.rs"] {
        let path = crate_root().join(relative);
        if path.exists() {
            let candidate = production_source(path);
            assert!(
                !candidate.contains("apply_with_proven_current"),
                "recovery and startup must retain the fully validating boundary"
            );
        }
    }
}

#[test]
fn checkpoint_pay_once_apply_is_confined_to_live_same_process_materialization() {
    let journal = production_source(crate_root().join("src/journal.rs"));
    let store = production_source(crate_root().join("src/store.rs"));
    let checkpoint = production_source(crate_root().join("src/store_journal_checkpoint.rs"));
    assert!(journal.contains("fn apply_validated_composite_mutation("));
    assert_eq!(
        format!("{store}\n{checkpoint}")
            .matches("apply_validated_composite_mutation(&transaction, mutation)")
            .count(),
        1,
        "only the live checkpoint materializer may consume retained mutation proofs"
    );

    let materializer = checkpoint
        .split_once("fn materialize_checkpoint_batch(")
        .expect("checkpoint materializer")
        .1;
    assert!(materializer.contains("apply_validated_composite_mutation"));
    assert!(materializer.contains("encoded.frame_hash()"));
    assert!(
        !materializer.contains("JournalFrame::decode"),
        "the live checkpoint must not re-prove an already validated frame per operation"
    );
    let pay_once_apply = journal
        .split_once("fn apply_validated_composite_mutation(")
        .expect("pay-once apply")
        .1
        .split_once("fn apply_meta_mutation(")
        .expect("pay-once apply end")
        .0;
    assert!(pay_once_apply.contains("mutation.expected_hash()"));

    for relative in ["src/recovery.rs", "src/startup.rs"] {
        let path = crate_root().join(relative);
        if path.exists() {
            let candidate = production_source(path);
            assert!(
                !candidate.contains("apply_validated_composite_mutation"),
                "recovery and startup must independently validate durable bytes"
            );
        }
    }
}

#[test]
// req: PERF-007, REC-001
fn journal_runtime_rotation_stays_with_the_shared_store_owner() {
    let store = production_source(crate_root().join("src/store.rs"));
    assert!(store.contains("mod journal_runtime;"));
    let runtime = production_source(crate_root().join("src/store_journal_runtime.rs"));
    assert!(runtime.contains("impl SharedRedb"));
    assert!(runtime.contains("fn journal_runtime("));
    assert!(runtime.contains("fn maybe_start_async_checkpoint("));
    let compact = without_whitespace(&runtime);
    assert!(compact.contains(
        "worker_shared.materialize_checkpoint_batch_with_locator(&batch,locator_capability)"
    ));
    assert!(
        compact_function(&runtime, "maybe_start_async_checkpoint")
            .contains("self.start_async_checkpoint(false,RotationRule::WhenRequired)")
    );
    // ADR-0417: the start retries once after completing a missing spare, so
    // the single capture and the spawn live in the one attempt it calls.
    assert!(
        compact_function(&runtime, "start_async_checkpoint")
            .contains("self.start_async_checkpoint_once(")
    );
    let checkpoint = compact_function(&runtime, "start_async_checkpoint_once");
    assert_eq!(
        checkpoint
            .matches("LocatorCapability::try_complete_from_source(")
            .count(),
        1
    );
    assert!(checkpoint.contains("covered_view.locator_capability().require_complete()?.clone()"));
    // The one capture precedes both ways the attempt starts its worker: in
    // place, or by rotation; only the worker spawn starts the thread.
    let capture = checkpoint
        .find("LocatorCapability::try_complete_from_source(")
        .unwrap();
    assert!(capture < checkpoint.find("self.start_in_place_checkpoint(").unwrap());
    assert!(capture < checkpoint.find("self.spawn_checkpoint_worker(").unwrap());
    assert!(!checkpoint.contains(".spawn(move||"));
    assert!(
        compact_function(&runtime, "start_in_place_checkpoint")
            .contains("self.spawn_checkpoint_worker(")
    );
    assert!(compact_function(&runtime, "spawn_checkpoint_worker").contains(".spawn(move||"));
    assert!(!runtime.contains("database.begin_write("));
    assert!(!runtime.contains("transaction.commit("));
    assert!(!runtime.contains("JournalFrame::decode"));
}

/// Each lookup captures one immutable directory from its exact private source
/// and combines it only with that access's own unsealed epoch deltas. Looking
/// up either half through mutable process-current indexes would allow source
/// publication between probes to manufacture absence or duplicate membership.
#[test]
fn paired_command_index_lookups_hold_one_transient_guard_across_both_probes() {
    let store = production_source(crate_root().join("src/store.rs"));
    let access = production_source(crate_root().join("src/store/transient_access.rs"));
    let write_access = access.split_once("impl RedbWriteAccess {").unwrap().1;
    let capture = compact_function(&store, "command_locator_generation");
    assert!(capture.contains(
        "Some(RedbWriteOwnership::Direct{predecessor,..})=>{predecessor.locator_capability()}"
    ));
    assert!(capture.contains(
        "Some(RedbWriteOwnership::Epoch(epoch))=>{epoch.composite_predecessor.locator_capability()}"
    ));
    assert!(capture.contains(
        "Some(RedbWriteOwnership::ServiceAudit{..})=>self.composite_predecessor.as_ref()"
    ));
    assert!(
        capture.contains("None=>returnErr(storage_error(StorageErrorKind::InvariantViolation))")
    );
    assert_eq!(
        capture
            .matches("capability.require_complete()?.clone()")
            .count(),
        1
    );
    assert!(!capture.contains("capture_checkpoint_root("));
    assert!(!capture.contains("transient_indexes"));
    assert!(!capture.contains("unpublished_command_indexes"));
    for (source, name, inherited, private) in [
        (
            store.as_str(),
            "command_segment_tail",
            "self.command_locator_generation()?.tail()",
            ".and_then(TransientIndexDelta::command_segment)",
        ),
        (
            write_access,
            "command_derived_member",
            "generation.capture_command_member(kind,exact_key)?",
            "delta.command_derived_member(kind,exact_key)",
        ),
        (
            write_access,
            "command_audit_record",
            "generation.capture_command_member(",
            "delta.command_audit_record(sequence)",
        ),
        (
            store.as_str(),
            "service_audit_sequences_for",
            ".command_audit_sequences_for(request_ids)?",
            "delta.command_audit_sequences_for(request_ids,&mutderived)?",
        ),
    ] {
        let body = compact_function(source, name);
        assert_eq!(
            body.matches("command_locator_generation()?").count(),
            1,
            "{name} captures one source-bound directory"
        );
        assert!(
            body.contains(inherited),
            "{name} probes its captured generation"
        );
        assert!(
            body.contains(private),
            "{name} probes only its own unsealed delta"
        );
        assert!(body.contains("epoch.transient_deltas"));
        for forbidden in [
            "transient_indexes",
            "unpublished_command_indexes",
            "capture_checkpoint_root(",
            ".begin_read(",
            "open_table(",
        ] {
            assert!(
                !body.contains(forbidden),
                "{name} must not select another source through {forbidden}"
            );
        }
        if matches!(name, "command_derived_member" | "command_audit_record") {
            assert!(body.contains("found.replace("));
            assert!(body.contains("StorageErrorKind::CorruptData"));
        }
    }
}

/// An apply that precedes the journal fence is a proven noncommit. Relabelling
/// its failure as `CommitStatusUnknown` would fence the command coordinator over
/// a retryable condition and hide the exact classification.
#[test]
fn pre_fence_apply_failures_are_not_relabelled_as_commit_status_unknown() {
    let source = read(crate_root().join("../riffdb-commit/src/command_records.rs"));
    let start = source
        .find("fn apply_group_deferred")
        .expect("deferred apply is present");
    let end = start
        + source[start..]
            .find("\n    }\n")
            .expect("deferred apply body terminates");
    let body = &source[start..end];
    assert!(
        !without_whitespace(body).contains("StorageErrorKind::CommitStatusUnknown"),
        "the pre-fence deferred apply must surface its exact storage cause instead of \
         reclassifying every failure as durability uncertainty"
    );
}

/// `SharedRedb::commit_durable` is the only lane that may advance the root an
/// operational reader can select.
///
/// A frontier-free read reuses one captured snapshot for every access taken
/// while `durable_commit_epoch` is unchanged, and only `commit_durable`
/// increments that epoch. A commit lane that opened its own write transaction
/// and committed it directly would advance redb's root without moving the
/// epoch, and a reused snapshot would then serve a root older than an
/// acknowledged write — which no behavioural test would catch, because every
/// single-access read would still look correct.
///
/// This is the complement of
/// `every_live_database_engine_commit_routes_through_the_epoch_boundary`, which
/// pins the `self.database.begin_write(` form and exempts whole files. A lane
/// that opens its own `Database` -- or one added to an exempt file -- carries
/// no `.database.` prefix and slips past that guard, so the shape asked here is
/// behavioural instead of lexical: does one function both open a write
/// transaction and commit it, without `commit_durable`?
///
/// The exceptions are named rather than left to be rediscovered. Each one
/// either owns a `Database` it opened itself against a stopped file, or runs
/// during recovery before any operational read exists.
#[test]
fn only_commit_durable_advances_a_root_an_operational_reader_can_select() {
    const RECOVERY_OR_STOPPED_FILE: &[(&str, &str)] = &[
        // Online backup materialization writes a fresh backup artifact file in
        // the backup directory from a pinned snapshot; no operational reader of
        // the source database can select its roots.
        ("backup.rs", "materialize_online_backup_database"),
        // Offline restore stamps own exclusive engines on stopped files. The
        // common incarnation helper consumes the engine opened by ordinary
        // backup restore or receipt-authorized private archive publication;
        // neither caller can serve operational readers during this transaction.
        ("backup.rs", "stamp_incarnation_with_validated_history"),
        // Same stopped-file watermark transaction; private materialization now
        // borrows its already owned engine instead of opening another one.
        ("backup.rs", "stamp_watermark_with_complete_history"),
        // Test-only downgrade fixture, likewise on a stopped database.
        ("fixtures.rs", "downgrade_all_index_rows_to_v1_fixture"),
        // Test-only corruption planting, likewise on a stopped database.
        ("fixtures.rs", "plant_malformed_population_row_fixture"),
        (
            "fixtures.rs",
            "plant_unreadable_projection_frontier_fixture",
        ),
        ("fixtures.rs", "replace_audit_row_with_stray_fence_fixture"),
        // Test-only admission row replacement (WP-984), on a stopped database.
        ("fixtures.rs", "replace_primary_admission_fixture"),
        // Test-only checkpoint strip, likewise on a stopped database.
        ("fixtures.rs", "strip_validated_prefix_checkpoint_fixture"),
        // Test-only withdrawal of completed validation, on a stopped database.
        ("fixtures.rs", "withdraw_completed_validation_fixture"),
        // History-stub hydration (ADR-0263 Amendment 1) rewrites a staged
        // maintenance restore copy, which no operational reader can select.
        ("history_stub.rs", "hydrate_stubs"),
        // Journal recovery, which runs before operational readiness is claimed.
        ("journal.rs", "replay_frames_for_path"),
        // Bounded V3 replay owns the same exclusive pre-readiness recovery
        // transaction; no operational reader can select its intermediate root.
        ("journal_recovery_stream.rs", "replay"),
        // Test-only synthetic promotion history (PRT-001), on a stopped
        // database with no journal sidecar.
        ("promotion_retirement_fixtures.rs", "commit_receipt"),
        // Test-only forgery overlay (ADR-0395): a write to a private
        // in-memory engine holding copied Audit rows, never a store.
        (
            "switchover_forgery_fixture.rs",
            "resolve_anchor_control_fixture",
        ),
        // Sidecar create for rebuildable derived state (ADR-0240). It is a
        // separate redb engine; operational readers of the primary never
        // select its roots, and command commits never wait on it.
        ("store.rs", "open_derived_database"),
        // ADR-0387 decision 11: the node-local control store is a separate
        // redb engine committed with immediate durability; database readers
        // never select its roots and command commits never wait on it.
        ("control_store.rs", "create"),
        ("control_store.rs", "write"),
    ];

    // The two control-store entries stay narrow: the file commits only its
    // own engine and never reaches the live database's commit path.
    let control_store = without_whitespace(&production_source(
        crate_root().join("src").join("control_store.rs"),
    ));
    for live in [
        "SharedRedb",
        "commit_durable",
        "RedbStore",
        "RedbSharedPorts",
        "RedbOperationalPorts",
        "RedbDormantPorts",
        "RedbWriteAccess",
        "DerivedWriteAccess",
    ] {
        assert!(
            !control_store.contains(live),
            "control_store.rs names the live store's `{live}`"
        );
    }

    let source_root = crate_root().join("src");
    let mut found = Vec::new();
    let mut paths: Vec<PathBuf> = fs::read_dir(&source_root)
        .expect("adapter sources are readable")
        .map(|entry| entry.expect("source entry").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "rs"))
        .collect();
    paths.sort();

    for path in paths {
        let name = path
            .file_name()
            .expect("source file name")
            .to_str()
            .expect("UTF-8 source file name")
            .to_owned();
        // Engine-mechanics microbenchmarks live behind `benchmark-support` and
        // drive their own `Database` handles; they are not an operational lane.
        if name == "benchmark_support.rs" {
            continue;
        }
        // Extracted `include!` test modules remain wholly under their owner's
        // `#[cfg(test)]` module and cannot define a production commit lane.
        if name.ends_with("_tests.rs") {
            continue;
        }
        for (function, body) in production_functions(&production_source(&path)) {
            if body.contains(".begin_write()")
                && body.contains(".commit()")
                && !body.contains("commit_durable")
            {
                found.push((name.clone(), function));
            }
        }
    }

    let expected: Vec<(String, String)> = RECOVERY_OR_STOPPED_FILE
        .iter()
        .map(|(file, function)| ((*file).to_owned(), (*function).to_owned()))
        .collect();
    found.sort();
    let mut expected = expected;
    expected.sort();
    assert_eq!(
        found, expected,
        "a redb write transaction is opened and committed without `commit_durable`. \
         If the new lane can run while operational reads are served, it must commit \
         through `commit_durable` so the durable commit epoch witnesses it; if it \
         cannot, name it above with the reason."
    );
}

/// Splits one production source into `(function name, body)` pairs, cutting at
/// each item-level `fn`. Bodies are approximate — they run to the next `fn` —
/// which is exactly what the commit-lane guard needs: it asks whether one
/// function both opens and commits a write transaction.
fn production_functions(source: &str) -> Vec<(String, String)> {
    let lines: Vec<&str> = source.lines().collect();
    let mut starts = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let indent = line.len() - line.trim_start().len();
        if indent > 4 {
            continue;
        }
        let trimmed = line.trim_start();
        let after_visibility = trimmed
            .strip_prefix("pub(crate) ")
            .or_else(|| trimmed.strip_prefix("pub(super) "))
            .or_else(|| trimmed.strip_prefix("pub "))
            .unwrap_or(trimmed);
        let declaration = after_visibility
            .strip_prefix("const ")
            .or_else(|| after_visibility.strip_prefix("async "))
            .unwrap_or(after_visibility);
        if let Some(rest) = declaration.strip_prefix("fn ")
            && let Some(name) = rest.split(['(', '<']).next()
            && !name.is_empty()
        {
            starts.push((index, name.to_owned()));
        }
    }
    let mut functions = Vec::new();
    for (position, (index, name)) in starts.iter().enumerate() {
        let end = starts
            .get(position + 1)
            .map_or(lines.len(), |(next, _)| *next);
        functions.push((name.clone(), lines[*index..end].join("\n")));
    }
    functions
}

// req: OUT-001, OUT-002, TXN-042, REC-004
/// ADR-0236 removed fresh-locator coverage. What survives is the absence order
/// the operational lookup must keep, and the bounded history fallback's scan
/// count staying crate-private evidence rather than a public surface.
#[test]
fn absence_resolution_keeps_its_order_and_its_evidence_private() {
    let source_dir = crate_root().join("src");
    let store = production_source(source_dir.join("store.rs"));
    assert!(
        !store.contains("pub fn fresh_locator_history_fallback_scans"),
        "scan-count evidence must remain crate-private"
    );
    assert!(
        !source_dir.join("fresh_locator_coverage.rs").exists(),
        "ADR-0236 removed the coverage module"
    );
    for retired in [
        "fresh_locator_proves_absence",
        "fresh_locator_allows_miss",
        "arm_fresh_locator_coverage",
        "fresh_locator_queued_segments_are_exact",
        "fresh_locator_expected_mutations",
    ] {
        assert!(
            !store.contains(retired),
            "ADR-0236 removed {retired} with the coverage mechanism"
        );
    }

    let application = without_whitespace(&production_source(source_dir.join("application.rs")));
    let operational = application
        .split_once("fncommand_outcome_from_operational_indexes(")
        .expect("operational lookup")
        .1
        .split_once("fncommand_derived_index_covers(")
        .expect("operational lookup end")
        .0;
    let locator = operational
        .find("ports.command_derived_member(")
        .expect("transient command-derived locator");
    let covers = operational
        .find("command_derived_index_covers(")
        .expect("command-derived coverage predicate");
    let scan = operational
        .find("JournalTable::Commits")
        .expect("bounded history fallback");
    assert!(
        locator < covers && covers < scan,
        "the transient locator read precedes the derived-index predicate, which precedes the scan"
    );
}

/// The `riffdb_catalog` crate path, not an identifier that only shares its
/// prefix (such as `riffdb_catalog_bundle`).
fn imports_catalog_crate(source: &str) -> bool {
    source
        .match_indices("riffdb_catalog")
        .any(|(index, name)| !source[index + name.len()..].starts_with('_'))
}

/// Production sources of the adapter: test modules and test-only files are
/// left out, so a test fixture that seeds the table is not a store operation.
fn production_sources() -> Vec<(PathBuf, String)> {
    let mut paths = Vec::new();
    collect_rust_sources(&crate_root().join("src"), &mut paths);
    paths.sort();
    paths
        .into_iter()
        .filter(|path| {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or("");
            name != "tests.rs" && !name.ends_with("_tests.rs")
        })
        .map(|path| {
            let source = without_whitespace(&production_source(&path));
            (path, source)
        })
        .collect()
}

/// Whether the statement that ends at `prefix` binds a mutable table.
fn binds_mutably(prefix: &str) -> bool {
    let statement_start = prefix.rfind([';', '{']).map_or(0, |start| start + 1);
    prefix[statement_start..].contains("letmut")
}

#[test]
// req: SGC-006
fn no_store_operation_deletes_or_rewrites_a_capability_record() {
    // `ADR-0381` decision 1. The record codec admits only the active record
    // and its revoked post-image (`capability_immutability`); this guard
    // closes the store side. The capability table is opened for writing in
    // exactly three owners: create and bootstrap insert once and refuse an
    // existing row, and revoke replaces the row only with the revoked
    // post-image of the exact record it read. Nothing removes a row, clears
    // the table or drops it.
    let owner_open = "letmuttable=transaction.open_table(CAPABILITIES)";
    let mut owners = Vec::new();
    for (path, source) in production_sources() {
        assert!(
            !source.contains("delete_table(CAPABILITIES)")
                && !source.contains("delete_table(crate::layout::CAPABILITIES)"),
            "{} drops the capability table",
            path.display()
        );
        for (index, _) in source.match_indices(owner_open) {
            let block = &source[index..];
            let block = block.split_once('}').map_or(block, |(block, _)| block);
            owners.push((path.clone(), block.to_owned()));
        }
        for name in [
            "open_table(CAPABILITIES)",
            "open_table(crate::layout::CAPABILITIES)",
        ] {
            for (index, _) in source.match_indices(name) {
                let prefix = &source[..index];
                if prefix.ends_with("letmuttable=transaction.") {
                    continue;
                }
                assert!(
                    !binds_mutably(prefix),
                    "{} opens the capability table for writing outside the owners",
                    path.display()
                );
            }
        }
    }
    assert_eq!(
        owners.len(),
        3,
        "exactly create, bootstrap and revoke write capability rows: {owners:?}"
    );
    let mut insert_once = 0;
    let mut revoke = 0;
    for (path, block) in &owners {
        assert!(
            [
                ".remove(",
                ".retain(",
                ".extract_if(",
                ".pop_first(",
                ".pop_last("
            ]
            .iter()
            .all(|removal| !block.contains(removal)),
            "{} removes a capability row",
            path.display()
        );
        assert_eq!(
            block.matches(".insert(").count(),
            1,
            "{} writes one capability row",
            path.display()
        );
        if block.contains(".is_some(){returnErr(invariant());") {
            insert_once += 1;
        } else if block.contains(".ok_or_else(invariant)?;")
            && block.contains("ifprior!=record{returnErr(invariant());")
        {
            revoke += 1;
        } else {
            panic!(
                "{}: a capability write that is neither insert-once nor the revoke of the record it read: {block}",
                path.display()
            );
        }
    }
    assert_eq!((insert_once, revoke), (2, 1));
}
