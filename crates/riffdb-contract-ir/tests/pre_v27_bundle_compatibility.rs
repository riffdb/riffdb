//! Stored pre-V27 bundles keep their bytes, identity, and recorded version.
//!
//! Every bundle compiled after the V27 cutoff is written as V27. The bundles
//! under `fixtures/compatibility/contract-bundle-pre-v27` were written by the
//! least-sufficient selection that preceded it and stand for bundles a
//! database already holds. Decoding one must reproduce its exact canonical
//! bytes and hash under its original version; nothing re-versions it.

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use riffdb_contract_ir::{BUNDLE_FORMAT_VERSION_V27, ContractBundle, MigrationBundleV1};

const INVENTORY: &str =
    include_str!("../../../fixtures/compatibility/contract-bundle-pre-v27/inventory-v1.txt");

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fixtures/compatibility/contract-bundle-pre-v27")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

struct Entry<'a> {
    file: &'a str,
    kind: &'a str,
    format_version: u32,
    hash: &'a str,
}

fn inventory() -> Vec<Entry<'static>> {
    let mut lines = INVENTORY.lines();
    assert_eq!(
        lines.next(),
        Some("format=riffdb-pre-v27-bundle-inventory-v1")
    );
    lines
        .filter(|line| !line.is_empty())
        .map(|line| {
            let fields = line.split(' ').collect::<Vec<_>>();
            let [file, kind, format_version, hash] = fields[..] else {
                panic!("inventory line has four fields: {line}");
            };
            Entry {
                file,
                kind,
                format_version: format_version.parse().expect("format version"),
                hash,
            }
        })
        .collect()
}

#[test]
fn every_frozen_pre_v27_bundle_decodes_to_its_exact_bytes_hash_and_version() {
    let entries = inventory();
    assert!(!entries.is_empty());
    let mut contract_versions = BTreeSet::new();
    for entry in &entries {
        let bytes = fs::read(fixture_root().join(entry.file)).expect("frozen fixture is readable");
        match entry.kind {
            "contract" => {
                let bundle = ContractBundle::decode(&bytes)
                    .unwrap_or_else(|error| panic!("{} decodes: {error:?}", entry.file));
                assert_eq!(bundle.canonical_bytes(), bytes, "{}", entry.file);
                assert_eq!(
                    hex(bundle.bundle_hash().as_bytes()),
                    entry.hash,
                    "{}",
                    entry.file
                );
                assert_eq!(bundle.format_version(), entry.format_version);
                assert_eq!(bundle.grammar_version(), entry.format_version);
                assert_eq!(bundle.ir_version(), entry.format_version);
                assert!(
                    bundle.format_version() < BUNDLE_FORMAT_VERSION_V27,
                    "{} is a pre-cutoff bundle",
                    entry.file
                );
                contract_versions.insert(bundle.format_version());
            }
            "migration" => {
                let bundle = MigrationBundleV1::decode(&bytes)
                    .unwrap_or_else(|error| panic!("{} decodes: {error:?}", entry.file));
                assert_eq!(bundle.canonical_bytes(), bytes, "{}", entry.file);
                assert_eq!(
                    hex(bundle.bundle_hash().as_bytes()),
                    entry.hash,
                    "{}",
                    entry.file
                );
                assert_eq!(entry.format_version, 1);
            }
            other => panic!("unknown inventory kind {other}"),
        }
    }
    assert_eq!(
        contract_versions.into_iter().collect::<Vec<_>>(),
        [1, 4, 8, 11, 12, 13, 14, 15, 20, 25, 26],
        "the frozen set spans the least-sufficient versions the compiler used to select"
    );
}

#[test]
fn the_inventory_names_exactly_the_frozen_files() {
    let listed = inventory()
        .into_iter()
        .map(|entry| entry.file.to_owned())
        .collect::<BTreeSet<_>>();
    let present = fs::read_dir(fixture_root())
        .expect("fixture directory")
        .map(|entry| {
            entry
                .expect("directory entry")
                .file_name()
                .into_string()
                .expect("fixture names are UTF-8")
        })
        .filter(|name| name.ends_with(".bundle"))
        .collect::<BTreeSet<_>>();
    assert_eq!(listed, present);
}

/// A migration fixture names the exact parent and candidate it was compiled
/// against, so the frozen contract bundles it references must be the frozen
/// ones beside it.
#[test]
fn frozen_migrations_bind_their_frozen_parent_and_candidate() {
    for (migration, parent, candidate) in [
        (
            "migration-required-field.migration.bundle",
            "migration-required-field-parent.contract.bundle",
            "migration-required-field-candidate.contract.bundle",
        ),
        (
            "migration-gate-a-ticketdesk.migration.bundle",
            "migration-gate-a-ticketdesk-parent.contract.bundle",
            "migration-gate-a-ticketdesk-successor.contract.bundle",
        ),
        (
            "migration-gate-b-structural-rows.migration.bundle",
            "migration-gate-b-structural-rows-parent.contract.bundle",
            "migration-gate-b-structural-rows-successor.contract.bundle",
        ),
        (
            "migration-gate-c-key-ownership.migration.bundle",
            "migration-gate-c-key-ownership-parent.contract.bundle",
            "migration-gate-c-key-ownership-successor.contract.bundle",
        ),
    ] {
        let read = |name: &str| fs::read(fixture_root().join(name)).expect("frozen fixture");
        let migration = MigrationBundleV1::decode(&read(migration)).expect("migration decodes");
        let parent = ContractBundle::decode(&read(parent)).expect("parent decodes");
        let candidate = ContractBundle::decode(&read(candidate)).expect("candidate decodes");
        assert_eq!(migration.parent_bundle_hash(), parent.bundle_hash());
        assert_eq!(migration.candidate_bundle_hash(), candidate.bundle_hash());
        assert_eq!(
            candidate.parent().expect("successor").bundle_hash(),
            parent.bundle_hash()
        );
    }
}
