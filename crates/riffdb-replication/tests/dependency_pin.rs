// req: REP-001
//! ADR-0387 decisions 1 and 2: OpenRaft is pinned exactly and reaches the
//! workspace only through `riffdb-replication`.
//!
//! The resolved graph in `Cargo.lock` is the evidence: it lists OpenRaft at
//! the pinned version, and `riffdb-replication` as the only package that
//! depends on it. The workspace manifest admits it with default features off
//! and `tokio-rt` only. WP-981's `check-consensus-confinement` extends this to
//! public items, protos, keys, errors, logs and metrics.

use std::path::{Path, PathBuf};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("crates/riffdb-replication sits two levels below the workspace root")
        .to_path_buf()
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()))
}

/// `(name, version, dependencies)` of every package in `Cargo.lock`.
fn lock_packages(lock: &str) -> Vec<(String, String, Vec<String>)> {
    let mut packages = Vec::new();
    for block in lock.split("[[package]]").skip(1) {
        let field = |key: &str| {
            block
                .lines()
                .find_map(|line| line.strip_prefix(&format!("{key} = \"")))
                .map(|rest| rest.trim_end_matches('"').to_string())
                .unwrap_or_default()
        };
        let dependencies = block
            .split_once("dependencies = [")
            .map(|(_, rest)| {
                rest.split(']')
                    .next()
                    .unwrap_or_default()
                    .lines()
                    .map(|line| line.trim().trim_end_matches(',').trim_matches('"'))
                    .filter(|line| !line.is_empty())
                    .map(|line| line.split(' ').next().unwrap_or_default().to_string())
                    .collect()
            })
            .unwrap_or_default();
        packages.push((field("name"), field("version"), dependencies));
    }
    packages
}

#[test]
fn openraft_is_pinned_and_confined_to_riffdb_replication() {
    let root = workspace_root();
    let packages = lock_packages(&read(&root.join("Cargo.lock")));

    let versions: Vec<_> = packages
        .iter()
        .filter(|(name, _, _)| name == "openraft")
        .map(|(_, v, _)| v.as_str())
        .collect();
    assert_eq!(
        versions,
        ["0.10.1"],
        "exactly one OpenRaft, at the ADR-0387 pin"
    );

    let dependents: Vec<_> = packages
        .iter()
        .filter(|(_, _, dependencies)| dependencies.iter().any(|d| d == "openraft"))
        .map(|(name, _, _)| name.as_str())
        .collect();
    assert_eq!(
        dependents,
        ["riffdb-replication"],
        "only riffdb-replication depends on OpenRaft"
    );

    let manifest = read(&root.join("Cargo.toml"));
    let pin = manifest
        .lines()
        .find(|line| line.starts_with("openraft = "))
        .expect("workspace pins openraft");
    assert_eq!(
        pin,
        r#"openraft = { version = "=0.10.1", default-features = false, features = ["tokio-rt"] }"#,
        "exact pin, default features off, tokio-rt only"
    );
}
