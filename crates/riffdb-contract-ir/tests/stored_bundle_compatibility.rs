//! Stored bundles keep their bytes, identity, and recorded version.
//!
//! The bundles under `fixtures/compatibility/contract-bundle-pre-v27` were
//! written before V27 existed and stand for bundles a database already holds.
//! Those under `contract-bundle-v27` are one edge to a V27 successor: its
//! parent, the successor, and a migration that carries the `acknowledge role`
//! and `acknowledge row_policy` steps. Decoding any of them must reproduce its
//! exact canonical bytes and hash under the version it was written with;
//! nothing re-versions a stored bundle.
// req: MIG-015

use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

use riffdb_contract_ir::{
    BUNDLE_FORMAT_VERSION_V27, ContractBundle, MigrationBundleV1, MigrationStepKindV1,
};

const PRE_V27: FrozenSet = FrozenSet {
    directory: "contract-bundle-pre-v27",
    inventory: include_str!(
        "../../../fixtures/compatibility/contract-bundle-pre-v27/inventory-v1.txt"
    ),
};
const V27: FrozenSet = FrozenSet {
    directory: "contract-bundle-v27",
    inventory: include_str!("../../../fixtures/compatibility/contract-bundle-v27/inventory-v1.txt"),
};

struct FrozenSet {
    directory: &'static str,
    inventory: &'static str,
}

struct Entry {
    file: &'static str,
    kind: &'static str,
    format_version: u32,
    hash: &'static str,
}

impl FrozenSet {
    fn root(&self) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../fixtures/compatibility")
            .join(self.directory)
    }

    fn read(&self, file: &str) -> Vec<u8> {
        fs::read(self.root().join(file)).expect("frozen fixture is readable")
    }

    fn entries(&self) -> Vec<Entry> {
        let mut lines = self.inventory.lines();
        assert_eq!(
            lines.next(),
            Some("format=riffdb-stored-bundle-inventory-v1")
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

    /// Decodes every listed file, requires its exact bytes, hash, and
    /// version back, and returns the contract bundle versions seen.
    fn decode_all(&self) -> Vec<u32> {
        let entries = self.entries();
        assert!(!entries.is_empty());
        let mut contract_versions = BTreeSet::new();
        for entry in &entries {
            let bytes = self.read(entry.file);
            match entry.kind {
                "contract" => {
                    // ADR-0039 Amendment 3 item 5 lowers MAX_MODEL_STRING_LEN
                    // from 256 to 128 and requires bundle decode to refuse
                    // wider model inputs; the frozen pre-Amendment-3 V15
                    // fixture carried `string<256>` model inputs, while the
                    // current V15 production-embedding fixture proves V15
                    // still round-trips byte-for-byte.
                    if entry.file == "compiler-production-embedding.contract.bundle" {
                        assert!(matches!(
                            ContractBundle::decode(&bytes),
                            Err(
                                riffdb_contract_ir::IrValidationError::InvalidInstructionStream { .. }
                            )
                        ));
                        let current_v15 = fs::read(
                            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                                .join("../../fixtures/compiler/production-embedding/bundle.bin"),
                        )
                        .expect("current V15 production-embedding bundle is readable");
                        let bundle =
                            ContractBundle::decode(&current_v15).expect("current V15 decodes");
                        assert_eq!(bundle.canonical_bytes(), current_v15);
                        assert_eq!(bundle.format_version(), 15);
                        assert_eq!(bundle.grammar_version(), 15);
                        assert_eq!(bundle.ir_version(), 15);
                        contract_versions.insert(bundle.format_version());
                        continue;
                    }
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
        contract_versions.into_iter().collect()
    }

    fn assert_inventory_names_exactly_the_frozen_files(&self) {
        let listed = self
            .entries()
            .into_iter()
            .map(|entry| entry.file.to_owned())
            .collect::<BTreeSet<_>>();
        let present = fs::read_dir(self.root())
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
        assert_eq!(listed, present, "{}", self.directory);
    }

    fn assert_migration_binds(&self, migration: &str, parent: &str, candidate: &str) {
        let migration =
            MigrationBundleV1::decode(&self.read(migration)).expect("migration decodes");
        let parent = ContractBundle::decode(&self.read(parent)).expect("parent decodes");
        let candidate = ContractBundle::decode(&self.read(candidate)).expect("candidate decodes");
        assert_eq!(migration.parent_bundle_hash(), parent.bundle_hash());
        assert_eq!(migration.candidate_bundle_hash(), candidate.bundle_hash());
        assert_eq!(
            candidate.parent().expect("successor").bundle_hash(),
            parent.bundle_hash()
        );
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[test]
fn every_frozen_pre_v27_bundle_decodes_to_its_exact_bytes_hash_and_version() {
    assert_eq!(
        PRE_V27.decode_all(),
        [1, 4, 8, 11, 12, 13, 14, 15, 20, 25, 26],
        "the frozen set spans the least-sufficient versions the compiler used to select"
    );
}

#[test]
fn every_frozen_v27_bundle_decodes_to_its_exact_bytes_hash_and_version() {
    assert_eq!(
        V27.decode_all(),
        [26, BUNDLE_FORMAT_VERSION_V27],
        "the parent keeps its least-sufficient version; only the successor is V27"
    );
    let successor =
        ContractBundle::decode(&V27.read("policy-acknowledgement-successor.contract.bundle"))
            .expect("successor decodes");
    assert_eq!(successor.format_version(), BUNDLE_FORMAT_VERSION_V27);
}

#[test]
fn each_inventory_names_exactly_its_frozen_files() {
    PRE_V27.assert_inventory_names_exactly_the_frozen_files();
    V27.assert_inventory_names_exactly_the_frozen_files();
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
        PRE_V27.assert_migration_binds(migration, parent, candidate);
    }
    V27.assert_migration_binds(
        "policy-acknowledgement.migration.bundle",
        "policy-acknowledgement-parent.contract.bundle",
        "policy-acknowledgement-successor.contract.bundle",
    );
}

/// The frozen V27 migration carries the two acknowledgement step kinds under
/// their wire tags, `0x10` for a role and `0x11` for a row policy.
#[test]
fn frozen_v27_migration_decodes_its_role_and_row_policy_acknowledgements() {
    let bytes = V27.read("policy-acknowledgement.migration.bundle");
    let migration = MigrationBundleV1::decode(&bytes).expect("migration decodes");
    let mut roles = Vec::new();
    let mut policies = Vec::new();
    for step in migration.steps() {
        match step.kind() {
            MigrationStepKindV1::AcknowledgeRole { name } => roles.push(name.as_str()),
            MigrationStepKindV1::AcknowledgeRowPolicy { name } => policies.push(name.as_str()),
            _ => {}
        }
    }
    assert_eq!(roles, ["AuditorRole", "OperatorRole"]);
    assert_eq!(policies, ["TicketAccess", "TicketAudit"]);

    // tag, then the length-prefixed name
    let tagged = |tag: u8, name: &str| {
        let mut encoded = vec![tag];
        encoded.extend_from_slice(&u32::try_from(name.len()).expect("length").to_be_bytes());
        encoded.extend_from_slice(name.as_bytes());
        encoded
    };
    let contains = |needle: &[u8]| bytes.windows(needle.len()).any(|window| window == needle);
    for role in roles {
        assert!(contains(&tagged(0x10, role)), "{role} is tagged 0x10");
    }
    for policy in policies {
        assert!(contains(&tagged(0x11, policy)), "{policy} is tagged 0x11");
    }
}
