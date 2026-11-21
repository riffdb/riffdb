//! The workflow-lease decode rule does not depend on the bundle version.
//!
//! A command that writes a lease-protected workflow entity outside the arm
//! that owns the binding cannot be compiled (see the compiler's
//! `workflow_lease_decision_writes` tests) and cannot be constructed as a
//! `CommandPlan`, so no such bundle exists at any version. What remains to
//! show is that the decoder treats one valid fenced decision identically
//! under every version able to carry it.
// req: DSL-001, CMP-001

use riffdb_contract_compiler::compile_contract_source;
use riffdb_contract_ir::{
    BUNDLE_FORMAT_VERSION_V25, BUNDLE_FORMAT_VERSION_V26, BUNDLE_FORMAT_VERSION_V27, ContractBundle,
};

const FENCED: &str =
    include_str!("../../../fixtures/workflows/compiler/valid/decision_lease_fenced.riff");

#[test]
fn a_fenced_decision_decodes_identically_under_v25_v26_and_v27() {
    let compiled = compile_contract_source(FENCED).expect("fenced decision compiles");
    assert_eq!(compiled.format_version(), BUNDLE_FORMAT_VERSION_V25);
    for version in [
        BUNDLE_FORMAT_VERSION_V25,
        BUNDLE_FORMAT_VERSION_V26,
        BUNDLE_FORMAT_VERSION_V27,
    ] {
        let framed = compiled
            .reencode_with_version_for_test(version)
            .unwrap_or_else(|error| panic!("V{version} frames: {error:?}"));
        let decoded = ContractBundle::decode(framed.canonical_bytes())
            .unwrap_or_else(|error| panic!("V{version} decodes: {error:?}"));
        assert_eq!(decoded.format_version(), version);
        assert_eq!(decoded.commands(), compiled.commands());
        assert_eq!(decoded.workflows(), compiled.workflows());
    }
}
