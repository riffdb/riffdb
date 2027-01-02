#![forbid(unsafe_code)]

//! Production dependency-policy guards for the hosted P1 server.

const MANIFEST: &str = include_str!("../Cargo.toml");
const LOCKFILE: &str = include_str!("../../../Cargo.lock");
const LIFECYCLE_SERVICE: &str = include_str!("../src/lifecycle_service.rs");
const LIFECYCLE: &str = include_str!("../src/lifecycle.rs");
const COLUMNAR_ADAPTER: &str = include_str!("../src/columnar_adapter.rs");
const COLUMNAR_WORKER: &str = include_str!("../src/columnar_worker.rs");
const COLUMNAR_VECTOR_VIEW: &str = include_str!("../src/columnar_vector_view.rs");
const COLUMNAR_FOLLOWER: &str = include_str!("../src/columnar_follower.rs");
const PROCESS_GRAPH: &str = include_str!("../src/process_graph.rs");

fn rust_sources(root: &std::path::Path) -> Vec<(std::path::PathBuf, String)> {
    fn visit(root: &std::path::Path, sources: &mut Vec<(std::path::PathBuf, String)>) {
        for entry in std::fs::read_dir(root).expect("read server source directory") {
            let path = entry.expect("read server source entry").path();
            if path.is_dir() {
                visit(&path, sources);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                let source = std::fs::read_to_string(&path).expect("read server Rust source");
                sources.push((path, source));
            }
        }
    }

    let mut sources = Vec::new();
    visit(root, &mut sources);
    sources.sort_by(|left, right| left.0.cmp(&right.0));
    sources
}

fn production_dependencies() -> &'static str {
    MANIFEST
        .split_once("[dependencies]")
        .expect("server dependencies section")
        .1
        .split_once("[dev-dependencies]")
        .expect("server dev-dependencies boundary")
        .0
}

fn development_dependencies() -> &'static str {
    MANIFEST
        .split_once("[dev-dependencies]")
        .expect("server dev-dependencies section")
        .1
        .split_once("[[test]]")
        .expect("server external-test boundary")
        .0
}

#[test]
// req: STO-023, REC-004, PERF-019
fn graceful_checkpoint_receipt_has_only_one_closed_output_path() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let sources = rust_sources(&root);
    let type_holders = sources
        .iter()
        .filter(|(_, source)| source.contains("GracefulCheckpointCloseReceiptV1"))
        .map(|(path, _)| {
            path.file_name()
                .expect("server source file")
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    assert_eq!(type_holders, ["process_graph.rs", "storage.rs"]);

    let daemon = std::fs::read_to_string(root.join("daemon.rs")).expect("read daemon");
    assert!(daemon.contains("emit_diagnostic(Diagnostic::Checkpoint(*shutdown_stages))"));
    for public_boundary in [
        "hosted_mcp.rs",
        "main.rs",
        "lifecycle.rs",
        "lifecycle_service.rs",
        "operational_status.rs",
        "runtime_support.rs",
    ] {
        let source = std::fs::read_to_string(root.join(public_boundary))
            .expect("read public boundary source");
        for forbidden in [
            "GracefulCheckpointCloseReceiptV1",
            "riffdb-graceful-checkpoint-close-v1",
            "format_checkpoint_close_v1_line",
        ] {
            assert!(
                !source.contains(forbidden),
                "{public_boundary} could expose graceful checkpoint receipt through {forbidden}"
            );
        }
    }

    let process_graph =
        std::fs::read_to_string(root.join("process_graph.rs")).expect("read process graph");
    let formatter = process_graph
        .split_once("pub(crate) fn format_checkpoint_close_v1_line")
        .expect("closed receipt formatter")
        .1
        .split_once("}")
        .expect("formatter end")
        .0;
    assert!(formatter.contains("self.checkpoint_close.format_v1_line()"));
    for forbidden in ["metrics", "Mcp", "Status", "Error", "path", "identity"] {
        assert!(!formatter.contains(forbidden));
    }
}

// req: PERF-019
#[test]
fn dedicated_production_threads_apply_the_fixed_stack_budget() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let library = std::fs::read_to_string(root.join("lib.rs")).expect("read server library");
    assert!(library.contains("pub(crate) use riffdb_storage_redb::PRODUCTION_THREAD_STACK_BYTES;"));
    for owner in [
        "daemon.rs",
        "shared_pools.rs",
        "retention_worker.rs",
        "columnar_follower.rs",
    ] {
        let source = std::fs::read_to_string(root.join(owner)).expect("read thread owner");
        assert!(
            source.contains(".stack_size(crate::PRODUCTION_THREAD_STACK_BYTES)"),
            "{owner} must apply the fixed production stack budget"
        );
    }
    // Workers migrated onto `shared_pools.rs` (ADR-0446 Decision 2) inherit
    // the fixed production stack budget from `shared_pools.rs`.
    for shared_delegator in [
        "port_driver.rs",
        "exact_text_adapter.rs",
        "projection_worker.rs",
        "columnar_worker.rs",
        "saga_worker.rs",
    ] {
        let source =
            std::fs::read_to_string(root.join(shared_delegator)).expect("read shared delegator");
        assert!(
            source.contains("crate::shared_pools::"),
            "{shared_delegator} must run on shared_pools.rs"
        );
    }
}

#[test]
fn lifecycle_wrappers_cover_the_symbolic_catalog_surface() {
    for source in [LIFECYCLE_SERVICE, LIFECYCLE] {
        assert!(
            source.contains("get_application_catalog"),
            "every lifecycle wrapper must fail closed or delegate the complete symbolic catalog surface"
        );
    }
    assert!(LIFECYCLE_SERVICE.contains(") -> ApplicationCatalogResult => DescribeContract;"));
}

#[test]
fn production_vector_adapter_admits_current_authoritative_rows_before_ranking() {
    assert!(COLUMNAR_ADAPTER.contains("vector_view::execute("));
    assert!(COLUMNAR_FOLLOWER.contains("vector_view::execute("));
    let execution = COLUMNAR_VECTOR_VIEW
        .split_once("fn trusted_commit_lag_ms(")
        .expect("vector execution boundary")
        .0;
    let evidence = execution
        .find("inspect_vector_evidence_bounded(")
        .expect("authoritative candidate and policy evidence");
    let admission = execution
        .find("ProductionVectorAdmission")
        .expect("current-model candidate admission");
    let ranking = execution
        .find("nearest_query_snapshot_with_cache(")
        .expect("admission-aware ranking");
    assert!(evidence < admission && admission < ranking);
    assert!(execution.contains("NonZeroU16::new(500)"));
    assert!(!execution.contains("nearest_query_snapshot("));
}

// req: REP-004, PRJ-005, PRJ-009
#[test]
fn follower_columnar_owner_has_no_primary_authority_or_artifact_selection() {
    for forbidden in [
        "SharedRedbOperationalPorts",
        "ColumnarRuntime::open(",
        "initialize_fresh_v1",
        "recover_expected_control",
        "record_candidate_failure",
        "publish_candidate",
        "open_unchecked_artifact",
        "servable_generation",
        "artifact_identity",
    ] {
        assert!(
            !COLUMNAR_FOLLOWER.contains(forbidden),
            "follower acquired {forbidden}"
        );
    }
    assert!(COLUMNAR_FOLLOWER.contains("RedbFollowerColumnarScratch::open("));
    assert!(COLUMNAR_FOLLOWER.contains("ValidatedColumnarV2Generation::prepare_streaming("));
    assert!(COLUMNAR_FOLLOWER.contains("validate_follower_columnar_controls("));
}

#[test]
// req: PERF-019, PRJ-008, PRJ-009, OQ-019, OQ-020, OQ-022
fn columnar_activation_is_private_single_worker_and_absent_from_public_surfaces() {
    let cold_registration = COLUMNAR_ADAPTER
        .split_once("pub(crate) fn open(\n        storage: SharedRedbOperationalPorts,")
        .expect("columnar cold registration boundary")
        .1
        .split_once("/// Shared notifier for register-before-read waits.")
        .expect("columnar cold registration end")
        .0;
    assert!(!cold_registration.contains("ColumnarEngine::open"));
    assert_eq!(
        COLUMNAR_ADAPTER
            .matches("ColumnarEngine::open_reusing_snapshot(")
            .count(),
        1
    );
    let production_adapter = COLUMNAR_ADAPTER
        .split_once("#[cfg(test)]")
        .expect("columnar adapter test boundary")
        .0;
    for request_owned_task in ["thread::spawn", "tokio::spawn", "JoinHandle"] {
        assert!(
            !production_adapter.contains(request_owned_task),
            "columnar request path acquired task ownership through `{request_owned_task}`"
        );
    }

    assert_eq!(
        COLUMNAR_WORKER
            .matches("crate::shared_pools::schedule_periodic(")
            .count(),
        1
    );
    let production_graph = PROCESS_GRAPH
        .split_once("#[cfg(test)]")
        .expect("process graph test boundary")
        .0;
    assert_eq!(
        production_graph
            .matches("RunningColumnarWorker::start(")
            .count(),
        1
    );
    assert!(COLUMNAR_WORKER.contains("RunningColumnarWorker([DERIVED_AUTHORITY])"));

    let source_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for public_boundary in ["config.rs", "daemon.rs", "hosted_mcp.rs", "main.rs"] {
        let source = std::fs::read_to_string(source_root.join(public_boundary))
            .expect("read public server boundary");
        for forbidden in [
            "columnar_activation",
            "columnar_prewarm",
            "columnar_eager",
            "prewarm_columnar",
            "eager_columnar",
        ] {
            assert!(
                !source.contains(forbidden),
                "{public_boundary} exposed private activation control `{forbidden}`"
            );
        }
    }
}

fn locked_version(package: &str) -> &'static str {
    let marker = format!("name = \"{package}\"\nversion = \"");
    LOCKFILE
        .split_once(&marker)
        .unwrap_or_else(|| panic!("missing locked package {package}"))
        .1
        .split_once('"')
        .expect("locked version terminator")
        .0
}

#[test]
// req: NET-005
fn production_transport_features_are_exact_default_disabled_and_confined() {
    let production = production_dependencies();
    assert!(MANIFEST.contains("[features]\ndefault = []"));
    assert!(production.contains(
        "riffdb-api-grpc = { version = \"0.3.3\", path = \"../riffdb-api-grpc\", default-features = false, features = [\"server\", \"client\"] }"
    ));
    assert!(production.contains(
        "tokio = { version = \"=1.54.1\", default-features = false, features = [\"macros\", \"net\", \"rt-multi-thread\", \"signal\", \"sync\", \"time\"] }"
    ));
    assert!(production.contains(
        "tonic = { version = \"=0.14.11\", default-features = false, features = [\"router\", \"server\", \"tls-ring\"] }"
    ));
    assert!(production.contains(
        "tokio-stream = { version = \"=0.1.19\", default-features = false, features = [\"net\"] }"
    ));
    assert!(production.contains(
        "futures-util = { version = \"=0.3.34\", default-features = false, features = [\"async-await\", \"std\"] }"
    ));
    assert!(production.contains(
        "rustls-pki-types = { version = \"=1.16.0\", default-features = false, features = [\"std\"] }"
    ));
    assert!(production.contains(
        "rustls-webpki = { version = \"=0.103.17\", default-features = false, features = [\"std\"] }"
    ));
    assert!(production.contains(
        "tokio-rustls = { version = \"=0.26.6\", default-features = false, features = [\"logging\", \"ring\", \"tls12\"] }"
    ));
    assert!(production.contains(
        "zeroize = { version = \"=1.9.2\", default-features = false, features = [\"alloc\"] }"
    ));
    assert!(production.contains(
        "axum = { version = \"=0.8.9\", default-features = false, features = [\"http1\", \"tokio\"] }"
    ));
    assert!(production.contains(
        "riffdb-api-mcp = { version = \"0.3.3\", path = \"../riffdb-api-mcp\", default-features = false, features = [\"streamable-http\"] }"
    ));

    for forbidden in [
        "riffdb-client-rust",
        "riffdb-proto",
        "base64 =",
        "features = [\"transport\"]",
        "channel",
        "compression",
        "gzip",
        "zstd",
        "tls-aws-lc",
        "ring =",
    ] {
        assert!(
            !production.contains(forbidden),
            "forbidden production dependency capability: {forbidden}"
        );
    }
    assert!(
        !production
            .lines()
            .any(|line| line.trim_start().starts_with("rustls ="))
    );
}

// req: PERF-014
#[test]
fn external_kill_fixture_feature_propagates_to_the_storage_backend() {
    assert!(MANIFEST.contains("\"riffdb-storage-redb/test-fixtures\","));
}

#[test]
fn client_and_public_message_helpers_remain_test_only() {
    let development = development_dependencies();
    assert!(development.contains("riffdb-client-rust"));
    assert!(development.contains("riffdb-proto"));
}

#[test]
// req: NET-005
fn lockfile_has_one_exact_ring_tls_stack_and_no_alternative_or_compression_stack() {
    // Workspace lockfile carries `base64 0.22.1` (server/drivers) and `base64 0.23.1`
    // (pulled solely by `kube` inside `riffdb-operator`, ADR-0443).
    assert_eq!(LOCKFILE.matches("name = \"base64\"").count(), 2);
    assert!(LOCKFILE.contains("name = \"base64\"\nversion = \"0.22.1\""));
    assert!(LOCKFILE.contains("name = \"base64\"\nversion = \"0.23.1\""));

    for (package, version) in [
        ("ring", "0.17.14"),
        ("rustls", "0.23.49"),
        ("rustls-pki-types", "1.16.0"),
        ("rustls-webpki", "0.103.17"),
        ("tokio-rustls", "0.26.6"),
    ] {
        assert_eq!(
            LOCKFILE.matches(&format!("name = \"{package}\"")).count(),
            1
        );
        assert_eq!(locked_version(package), version);
    }

    for forbidden_package in [
        "native-tls",
        "openssl",
        "aws-lc-rs",
        "aws-lc-sys",
        "flate2",
        "zstd",
        "brotli",
    ] {
        assert!(
            !LOCKFILE.contains(&format!("name = \"{forbidden_package}\"")),
            "forbidden locked transport package: {forbidden_package}"
        );
    }
}

#[test]
fn cryptography_is_nameable_only_by_reviewed_transport_manifests_and_server_source() {
    let workspace = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(std::path::Path::parent)
        .expect("workspace root");
    for crate_name in [
        "riffdb-service",
        "riffdb-commit",
        "riffdb-storage-api",
        "riffdb-storage-redb",
        "riffdb-runtime",
    ] {
        let crate_root = workspace.join("crates").join(crate_name);
        let manifest = std::fs::read_to_string(crate_root.join("Cargo.toml"))
            .expect("read confined crate manifest");
        for forbidden in ["rustls =", "tokio-rustls =", "ring =", "tls-ring"] {
            assert!(
                !manifest.contains(forbidden),
                "{crate_name} named confined TLS dependency `{forbidden}`"
            );
        }
        for (path, source) in rust_sources(&crate_root.join("src")) {
            for forbidden in [
                "rustls::",
                "tokio_rustls::",
                "use ring::",
                "ring::aead",
                "ring::digest",
                "ring::rand",
                "ring::signature",
            ] {
                assert!(
                    !source.contains(forbidden),
                    "confined source {} named `{forbidden}`",
                    path.display()
                );
            }
        }
    }
    // ADR-0393 decision 11: riffdb-config issues certificates, so it names
    // ring for signatures, key-identifier digests and the caller's random
    // source, by these paths only, and nothing else of the TLS stack.
    let config_root = workspace.join("crates").join("riffdb-config");
    let manifest = std::fs::read_to_string(config_root.join("Cargo.toml"))
        .expect("read riffdb-config manifest");
    assert_eq!(config_manifest_violations(&manifest), Vec::<String>::new());
    for (path, source) in rust_sources(&config_root.join("src")) {
        assert_eq!(
            config_source_violations(&source),
            Vec::<String>::new(),
            "riffdb-config source {}",
            path.display()
        );
    }
}

/// The one ring declaration riffdb-config's manifest may carry.
const CONFIG_RING_DEPENDENCY: &str = "ring = { version = \"=0.17.14\", default-features = false }";

/// The ring paths riffdb-config's source may name (ADR-0393 decision 11).
const CONFIG_RING_PATHS: [&str; 7] = [
    "ring::rand::SystemRandom",
    "ring::rand::SecureRandom",
    "ring::signature::ECDSA_P256_SHA256_ASN1_SIGNING",
    "ring::signature::EcdsaKeyPair",
    "ring::signature::KeyPair",
    "ring::digest::digest",
    "ring::digest::SHA256",
];

/// What riffdb-config's manifest names of the TLS stack beyond its one
/// reviewed ring dependency. Dev-dependencies may name the verifier tests
/// check issued chains with, and tool metadata only names those.
fn config_manifest_violations(manifest: &str) -> Vec<String> {
    let mut violations = Vec::new();
    let mut section = "";
    let mut ring_declared = 0_usize;
    for line in manifest.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with('#') {
            continue;
        }
        let compact = trimmed.replace([' ', '\t'], "");
        if compact.contains("package=\"ring\"") || compact.contains("package='ring'") {
            violations.push(format!("{section} renames ring: {trimmed}"));
        }
        if trimmed.starts_with('[') {
            section = trimmed;
            if compact.ends_with(".ring]") || compact.contains(".ring.") {
                violations.push(format!("ring declared by table: {trimmed}"));
            }
            continue;
        }
        if section.ends_with("dev-dependencies]") || section.starts_with("[package.metadata.") {
            continue;
        }
        for forbidden in [
            "rustls",
            "tls-ring",
            "webpki",
            "openssl",
            "aws-lc",
            "native-tls",
        ] {
            if trimmed.contains(forbidden) {
                violations.push(format!("{section} names `{forbidden}`"));
            }
        }
        if trimmed.starts_with("ring") {
            if (section, trimmed) == ("[dependencies]", CONFIG_RING_DEPENDENCY) {
                ring_declared += 1;
            } else {
                violations.push(format!("{section} declares ring as `{trimmed}`"));
            }
        }
    }
    if ring_declared != 1 {
        violations.push(format!("ring declared {ring_declared} times"));
    }
    violations
}

/// What riffdb-config's source names of the TLS stack beyond
/// [`CONFIG_RING_PATHS`]: any other ring path, a grouped or glob import, a
/// leading-`::` path, or an alias of the crate.
fn config_source_violations(source: &str) -> Vec<String> {
    let mut violations = Vec::new();
    for forbidden in ["rustls::", "tokio_rustls::", "webpki::"] {
        if source.contains(forbidden) {
            violations.push(format!("names `{forbidden}`"));
        }
    }
    let identifier = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_';
    let path_byte = |byte: u8| identifier(byte) || byte == b':';
    let bytes = source.as_bytes();
    for (at, _) in source.match_indices("ring") {
        let end = at + "ring".len();
        if bytes.get(end).copied().is_some_and(identifier) {
            continue;
        }
        // `String`, or `module::ring` under some other path, is not the
        // crate; `::ring` and a bare `ring` are.
        let before = &bytes[..at];
        let qualified = before.ends_with(b"::");
        let owner = if qualified {
            &before[..before.len() - 2]
        } else {
            before
        };
        if owner.last().copied().is_some_and(identifier) {
            continue;
        }
        if !qualified && before.last().copied().is_some_and(|byte| byte == b':') {
            continue;
        }
        let rest = source[end..].trim_start();
        if rest.starts_with("as ") || rest.starts_with("as\t") || rest.starts_with("as\n") {
            violations.push(format!(
                "aliases ring: `ring {}`",
                &rest[..rest.len().min(16)]
            ));
            continue;
        }
        if !source[end..].starts_with("::") {
            continue;
        }
        let path_end = bytes[at..]
            .iter()
            .position(|byte| !path_byte(*byte))
            .map_or(bytes.len(), |length| at + length);
        let named = &source[at..path_end];
        if qualified || !CONFIG_RING_PATHS.contains(&named) {
            violations.push(format!(
                "names `{}{named}`",
                if qualified { "::" } else { "" }
            ));
        }
    }
    violations
}

#[test]
fn the_riffdb_config_ring_allow_list_refuses_every_bypass() {
    let reviewed = "[package]\nname = \"riffdb-config\"\n\n[dependencies]\n\
        ring = { version = \"=0.17.14\", default-features = false }\n\n\
        [dev-dependencies]\nrustls-webpki = { version = \"=0.103.16\" }\n";
    assert_eq!(config_manifest_violations(reviewed), Vec::<String>::new());
    for bypass in [
        // A rename of ring under another name.
        "[dependencies]\nring = { version = \"=0.17.14\", default-features = false }\n\
         crypto = { version = \"=0.17.14\", package = \"ring\" }\n",
        // ring as a table.
        "[dependencies.ring]\nversion = \"=0.17.14\"\n",
        // ring outside [dependencies].
        "[dependencies]\nring = { version = \"=0.17.14\", default-features = false }\n\
         [target.'cfg(unix)'.dependencies]\nring = { version = \"=0.17.14\" }\n",
        "[dependencies]\nring = { version = \"=0.17.14\", default-features = false }\n\
         [build-dependencies]\nring = { version = \"=0.17.14\" }\n",
        // Another feature set.
        "[dependencies]\nring = { version = \"=0.17.14\" }\n",
        // The TLS stack itself.
        "[dependencies]\nring = { version = \"=0.17.14\", default-features = false }\n\
         rustls = { version = \"=0.23.46\" }\n",
    ] {
        assert!(
            !config_manifest_violations(bypass).is_empty(),
            "manifest bypass accepted:\n{bypass}"
        );
    }

    let reviewed = "use ring::rand::SystemRandom;\nuse ring::signature::KeyPair as _;\n\
        let digest = ring::digest::digest(&ring::digest::SHA256, key);\n\
        let text = String::with_capacity(8);\nlet spring = 1;\nmod_ring::helper();\n";
    assert_eq!(config_source_violations(reviewed), Vec::<String>::new());
    for bypass in [
        "use ::ring::aead::LessSafeKey;",
        "let key = ::ring::rand::SystemRandom::new();",
        "use ring as crypto;",
        "extern crate ring as crypto;",
        "use ::ring as crypto;",
        "use ring::{aead, rand};",
        "use ring::rand::*;",
        "use ring::aead::LessSafeKey;",
        "let pair = ring::agreement::EphemeralPrivateKey::generate;",
        "use rustls::ClientConfig;",
    ] {
        assert!(
            !config_source_violations(bypass).is_empty(),
            "source bypass accepted: {bypass}"
        );
    }
}

// ADR-0399: before 1.0 startup never drives an index migration.
#[test]
fn server_source_drives_no_index_migration() {
    let source_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let sources = rust_sources(&source_root);
    for forbidden in [
        "CatalogIndexMigration",
        "IndexMigrationPort",
        "RedbIndexMigration",
        "drive_index_migration",
    ] {
        for (path, source) in &sources {
            assert!(
                !source.contains(forbidden),
                "server source {} retained index migration through `{forbidden}`",
                path.display()
            );
        }
    }
}

#[test]
fn recovery_abort_controller_is_closed_and_absent_from_riffdbd_entrypoint() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let main = std::fs::read_to_string(root.join("main.rs")).expect("read riffdbd main");
    let daemon = std::fs::read_to_string(root.join("daemon.rs")).expect("read daemon");
    let controller = std::fs::read_to_string(root.join("maintenance_recovery_controller.rs"))
        .expect("read recovery controller");

    assert!(main.contains("riffdb_server::riffdbd_main()"));
    for forbidden in [
        "test_fixtures",
        "MaintenanceRecoveryTestPoint",
        "RIFFDB_WP190",
        "std::env",
    ] {
        assert!(
            !main.contains(forbidden),
            "normal riffdbd entrypoint acquired recovery fixture trigger `{forbidden}`"
        );
    }
    assert!(
        daemon
            .contains("run_from_process(MaintenanceRecoveryController::disabled(), &mut logging)")
    );
    assert!(daemon.contains("#[cfg(feature = \"test-fixtures\")]"));
    assert!(!controller.contains("std::env"));
    assert!(!controller.contains("args_os"));
    assert!(!controller.contains("RIFFDB_"));
}

/// The body of the first `fn name(` item in `source`, through its closing
/// brace at module or impl indentation.
fn function_body<'a>(source: &'a str, name: &str) -> &'a str {
    let start = source
        .find(&format!("fn {name}("))
        .unwrap_or_else(|| panic!("function {name} is defined"));
    let rest = &source[start..];
    let end = [rest.find("\n}\n"), rest.find("\n    }\n")]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or_else(|| panic!("function {name} ends"));
    &rest[..end]
}

// Every status read reaches receipts through the lock-free reader alone: none
// of the status paths, nor the pure helpers they build observations with,
// names the maintenance slot, the online receipt lock or a writer lock, and
// the reader itself mutates nothing and takes no lock (ADR-0389 decisions 1
// to 3).
// req: MSC-003, MSC-005
#[test]
fn maintenance_status_reads_take_no_slot_custody_or_receipt_lock() {
    const STATUS: &str = include_str!("../src/maintenance_status.rs");
    const ADAPTER: &str = include_str!("../src/maintenance_adapter.rs");
    const SCRUB: &str = include_str!("../src/maintenance_scrub_adapter.rs");
    const ARCHIVE: &str = include_str!("../src/maintenance_archive_adapter.rs");
    const READER: &str =
        include_str!("../../riffdb-storage-redb/src/maintenance/receipt_reader.rs");
    const SLOT_ACCESS: [&str; 10] = [
        ".read()",
        ".try_read()",
        ".write()",
        ".try_write()",
        "lock_online_receipt",
        "ordinary_ref",
        "ordinary_mut",
        "RwLock",
        "Mutex",
        "Condvar",
    ];
    let helpers = [
        function_body(ADAPTER, "observation_from_status"),
        function_body(ADAPTER, "receipt_observation"),
        function_body(ADAPTER, "retire_receipt_observation"),
        function_body(ADAPTER, "map_observation_error"),
        function_body(ADAPTER, "online_receipt_to_compat_v1"),
        function_body(SCRUB, "observation"),
        function_body(ARCHIVE, "observation"),
    ];
    for (name, source) in std::iter::once(("maintenance_status.rs", STATUS))
        .chain(helpers.iter().map(|body| ("status helper", *body)))
    {
        for forbidden in SLOT_ACCESS {
            assert!(
                !source.contains(forbidden),
                "{name} must not reach the maintenance slot or a lock: found {forbidden}"
            );
        }
    }
    for executor in [
        "status::observe_receipt(&observation_controller",
        "status::observe_contract_migration(&observation_controller",
        "status::resolve_contract_migration_lineage(",
        "InstallationMigrationReceiptReader::new(self.storage.receipts().clone())",
    ] {
        assert!(
            ADAPTER.contains(executor),
            "the status port is served by the lock-free status path: {executor}"
        );
    }
    for removed in [
        "observation_cache",
        "cache_observation",
        "cached_observation",
    ] {
        assert!(
            !ADAPTER.contains(removed) && !STATUS.contains(removed),
            "no observation cache may remain on MaintenanceController: found {removed}"
        );
    }
    for forbidden in SLOT_ACCESS.into_iter().chain([
        "remove_file",
        "rename(",
        "create_dir",
        "OpenOptions",
        "write_all",
    ]) {
        assert!(
            !READER.contains(forbidden),
            "the receipt reader takes no lock and mutates nothing: found {forbidden}"
        );
    }
}

/// ADR-0410 Amendment 1: the control-plane registration intent is
/// unreachable from every request handler, configuration value, CLI command
/// and public RPC. Across every workspace crate's sources, only the
/// coordinator that defines it and the server's control-plane host
/// registrar name the intent or its submission, and only the host binds the
/// registration authority to admission.
#[test]
// req: CPC-012
fn the_control_plane_registration_intent_is_built_only_by_the_control_plane_host() {
    const HOST: &str = "riffdb-server/src/control_plane_host.rs";
    const REGISTRAR: &str = "riffdb-server/src/control_plane_host/registrations.rs";
    let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the crates directory");
    let mut seen = std::collections::BTreeSet::new();
    for entry in std::fs::read_dir(crates).expect("read crates directory") {
        let source = entry.expect("read crate entry").path().join("src");
        if !source.is_dir() {
            continue;
        }
        for (path, text) in rust_sources(&source) {
            let relative = path
                .strip_prefix(crates)
                .expect("a crate source")
                .to_string_lossy()
                .replace('\\', "/");
            let in_commit = relative.starts_with("riffdb-commit/src/");
            for token in ["ControlRegistrationIntent", "submit_control_registration"] {
                if text.contains(token) {
                    assert!(
                        in_commit || relative == REGISTRAR,
                        "{relative} names {token}: only the control-plane host builds a control-plane registration"
                    );
                    seen.insert((token, in_commit));
                }
            }
            for token in ["ControlRegistrationAuthority", ".with_registration("] {
                if text.contains(token) {
                    assert!(
                        in_commit || relative == HOST || relative == REGISTRAR,
                        "{relative} names {token}: only the control-plane host binds the registration authority"
                    );
                }
            }
        }
    }
    // The scan found the definition and the one builder.
    for expected in [
        ("ControlRegistrationIntent", true),
        ("ControlRegistrationIntent", false),
        ("submit_control_registration", true),
        ("submit_control_registration", false),
    ] {
        assert!(seen.contains(&expected), "missing {expected:?}");
    }
}
