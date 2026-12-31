//! Dependency-isolation and explicit-guarantee tests.

#![forbid(unsafe_code)]

use riffdb_budget_comparison_core::{GuaranteeLevel, postgres_guarantee_profile};
use riffdb_budget_comparison_postgres::{POSTGRES_IMAGE, SCHEMA_SQL, is_postgres_19_version_num};

#[test]
fn guarantee_profile_names_every_deliberate_gap() {
    let profile = postgres_guarantee_profile();
    assert_eq!(profile.idempotency, GuaranteeLevel::Unsupported);
    assert_eq!(profile.durable_events, GuaranteeLevel::Unsupported);
    assert_eq!(profile.provenance, GuaranteeLevel::Unsupported);
    assert_eq!(profile.outbox, GuaranteeLevel::Unsupported);
    assert_eq!(profile.projections, GuaranteeLevel::Unsupported);
    assert_eq!(profile.authorization, GuaranteeLevel::Unsupported);
}

#[test]
fn postgres_baseline_is_structurally_isolated_from_production() {
    let root_manifest = include_str!("../../../Cargo.toml");
    let root_lock = include_str!("../../../Cargo.lock");
    assert!(!root_manifest.contains("budget-comparison"));
    assert!(!root_manifest.contains("postgres"));
    assert!(!root_lock.contains("name = \"postgres\""));

    let nested_manifest = include_str!("../Cargo.toml");
    let adapter_manifest = include_str!("../postgres/Cargo.toml");
    let core_manifest = include_str!("../core/Cargo.toml");
    assert_eq!(
        workspace_members(nested_manifest),
        ["core", "postgres", "riffdb-grpc", "safety-evidence"]
    );
    assert!(adapter_manifest.contains("version = \"=0.19.14\""));
    assert!(adapter_manifest.contains("default-features = false"));
    assert!(core_manifest.contains("version = \"=1.0.158\""));
    assert!(core_manifest.contains("features = [\"std\"]"));
}

fn workspace_members(manifest: &str) -> Vec<&str> {
    let workspace = manifest
        .split_once("[workspace]\n")
        .expect("comparison manifest has a workspace section")
        .1
        .split_once("\n[workspace.package]")
        .expect("workspace section has an exact end")
        .0;
    let assignment = workspace
        .lines()
        .map(str::trim)
        .find(|line| line.starts_with("members = "))
        .expect("workspace has an actual members assignment");
    assignment
        .strip_prefix("members = [")
        .and_then(|value| value.strip_suffix(']'))
        .expect("workspace members use one bounded array")
        .split(',')
        .map(str::trim)
        .map(|member| {
            member
                .strip_prefix('"')
                .and_then(|value| value.strip_suffix('"'))
                .expect("workspace member is a quoted path")
        })
        .collect()
}

#[test]
fn schema_and_ci_image_freeze_concurrency_assumptions() {
    assert!(SCHEMA_SQL.contains("CHECK (allocated_amount >= 0.00)"));
    assert!(SCHEMA_SQL.contains("CHECK (allocated_amount <= approved_amount)"));
    assert_eq!(
        POSTGRES_IMAGE,
        "postgres:19.0-trixie@sha256:a3b48114862b375a73475637947e96ac529f8833eb805f85e9b3c7257e5f03e8"
    );
    assert!(is_postgres_19_version_num("190000"));
    assert!(is_postgres_19_version_num("190003"));
    assert!(!is_postgres_19_version_num("180004"));
    assert!(!is_postgres_19_version_num("19000"));
    assert!(!is_postgres_19_version_num("1900000"));
    assert!(!is_postgres_19_version_num("19000a"));
}
