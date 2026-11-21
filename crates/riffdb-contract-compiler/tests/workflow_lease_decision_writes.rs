//! F-100: writes to a lease-protected workflow entity in a decision command.
//!
//! A sealed decision arm may write only the bindings it owns and the binding
//! its decision consumes, and a decision command has no effects outside its
//! arms. Both rules are what keep a lease-protected row from being written on
//! a path that never executes that row's lease operation. Each is refused by
//! the compiler at the offending write, for a genesis contract and for a
//! successor that changes nothing else.
// req: DSL-001, CMP-001

use riffdb_contract_compiler::{
    CompilationError, CompilerDiagnostic, CompilerDiagnosticCause, CompilerDiagnosticCode,
    compile_contract_source, compile_contract_successor,
};
use riffdb_contract_ir::ContractBundle;

const FENCED: &str =
    include_str!("../../../fixtures/workflows/compiler/valid/decision_lease_fenced.riff");
const ARM_WRITES_FOREIGN_BINDING: &str = include_str!(
    "../../../fixtures/workflows/compiler/invalid/decision_arm_foreign_lease_write.riff"
);
const TOP_LEVEL_WRITE: &str = include_str!(
    "../../../fixtures/workflows/compiler/invalid/decision_top_level_lease_write.riff"
);

/// The unfenced write both invalid fixtures add to the valid one.
const UNFENCED_WRITE: &str = "set job.revision = job.revision + 1";
const WRITE_TARGET: &str = "job.revision";
const JOB_BINDING: &str = "Job(tenant_id, job_id) as job";

fn only_diagnostic(error: &CompilationError) -> &CompilerDiagnostic {
    let diagnostics = error
        .semantic()
        .expect("a semantic refusal, not a syntax error")
        .as_slice();
    assert_eq!(
        diagnostics.len(),
        1,
        "exactly one diagnostic names the write: {diagnostics:?}"
    );
    &diagnostics[0]
}

fn write_offset(source: &str) -> usize {
    source
        .rfind(UNFENCED_WRITE)
        .expect("fixture contains the unfenced write")
}

fn assert_arm_write_refused(source: &str, error: &CompilationError) {
    let diagnostic = only_diagnostic(error);
    assert_eq!(diagnostic.code(), CompilerDiagnosticCode::InvalidMutation);
    assert_eq!(
        diagnostic.cause(),
        Some(CompilerDiagnosticCause::WriteOutsideOwningDecisionArm)
    );
    let target = write_offset(source) + UNFENCED_WRITE.find(WRITE_TARGET).expect("write target");
    assert_eq!(diagnostic.primary_span().start() as usize, target);
    assert_eq!(
        diagnostic.primary_span().end() as usize,
        target + WRITE_TARGET.len()
    );
    let binding = source.find(JOB_BINDING).expect("job binding declaration");
    let related = diagnostic
        .related_span()
        .expect("the written binding's declaration is the related span");
    assert_eq!(related.start() as usize, binding);
    assert!(
        source[related.start() as usize..related.end() as usize]
            .starts_with("Job(tenant_id, job_id)")
    );
}

fn assert_top_level_write_refused(source: &str, error: &CompilationError) {
    let diagnostic = only_diagnostic(error);
    assert_eq!(diagnostic.code(), CompilerDiagnosticCode::InvalidMutation);
    let statement = write_offset(source);
    assert_eq!(diagnostic.primary_span().start() as usize, statement);
    assert_eq!(
        &source[statement..diagnostic.primary_span().end() as usize],
        UNFENCED_WRITE
    );
}

fn successor_source(source: &str) -> String {
    let successor = source.replacen("version 1", "version 2", 1);
    assert_ne!(successor, source);
    successor
}

fn fenced_parent() -> ContractBundle {
    compile_contract_source(FENCED).expect("fenced decision contract compiles")
}

#[test]
fn fenced_decision_contract_compiles_as_genesis_and_as_unchanged_successor() {
    let parent = fenced_parent();
    let successor = compile_contract_successor(&successor_source(FENCED), &parent)
        .expect("unchanged successor compiles");
    assert_eq!(
        ContractBundle::decode(successor.canonical_bytes()).expect("successor decodes"),
        successor
    );
}

#[test]
fn genesis_arm_writing_another_decisions_lease_protected_binding_is_refused_at_the_write() {
    let error = compile_contract_source(ARM_WRITES_FOREIGN_BINDING)
        .expect_err("an arm may not write a lease-protected binding it does not own");
    assert_arm_write_refused(ARM_WRITES_FOREIGN_BINDING, &error);
}

#[test]
fn successor_arm_writing_another_decisions_lease_protected_binding_is_refused_at_the_write() {
    let source = successor_source(ARM_WRITES_FOREIGN_BINDING);
    let error = compile_contract_successor(&source, &fenced_parent())
        .expect_err("a successor with no role change is held to the same rule");
    assert_arm_write_refused(&source, &error);
}

#[test]
fn genesis_top_level_write_to_lease_protected_binding_beside_decisions_is_refused_at_the_write() {
    let error = compile_contract_source(TOP_LEVEL_WRITE)
        .expect_err("a decision command has no effects outside its arms");
    assert_top_level_write_refused(TOP_LEVEL_WRITE, &error);
}

#[test]
fn successor_top_level_write_to_lease_protected_binding_beside_decisions_is_refused_at_the_write() {
    let source = successor_source(TOP_LEVEL_WRITE);
    let error = compile_contract_successor(&source, &fenced_parent())
        .expect_err("a successor with no role change is held to the same rule");
    assert_top_level_write_refused(&source, &error);
}

/// The rule holds when the successor is a V27 bundle too: adding a role
/// changes the bundle version, not what an arm may write.
#[test]
fn role_adding_successor_is_held_to_the_same_rules() {
    const ROLE: &str = "  role Worker {\n    commands (Annotate)\n  }\n  command Annotate {";
    let parent = fenced_parent();
    let with_role = |source: &str| {
        let changed = successor_source(source).replacen("  command Annotate {", ROLE, 1);
        assert!(changed.contains("role Worker"));
        changed
    };
    let fenced = compile_contract_successor(&with_role(FENCED), &parent)
        .expect("fenced role-adding successor compiles");
    assert_eq!(
        fenced.format_version(),
        riffdb_contract_ir::BUNDLE_FORMAT_VERSION_V27
    );
    assert_eq!(
        ContractBundle::decode(fenced.canonical_bytes()).expect("V27 successor decodes"),
        fenced
    );

    let arm = with_role(ARM_WRITES_FOREIGN_BINDING);
    let error = compile_contract_successor(&arm, &parent).expect_err("arm write refused");
    assert_arm_write_refused(&arm, &error);
    let top = with_role(TOP_LEVEL_WRITE);
    let error = compile_contract_successor(&top, &parent).expect_err("top-level write refused");
    assert_top_level_write_refused(&top, &error);
}

/// A fence in the offending arm does not make the write legal: the executable
/// IR refuses any arm that finalizes a binding it does not own, so the
/// compiler names the write rather than surfacing an unlocated IR refusal.
#[test]
fn a_fence_in_the_arm_does_not_license_a_write_to_a_binding_it_does_not_own() {
    let fenced_foreign_write = ARM_WRITES_FOREIGN_BINDING.replacen(
        "        set job.revision = job.revision + 1\n",
        concat!(
            "        lease fence execution on job owner owner_id fencing_token fencing_token ",
            "revision expected_revision\n",
            "          stale OtherStale {}\n",
            "          invalid OtherInvalid {}\n",
            "          expired OtherExpired {}\n",
            "        set job.revision = job.revision + 1\n",
        ),
        1,
    );
    assert_ne!(fenced_foreign_write, ARM_WRITES_FOREIGN_BINDING);
    let error = compile_contract_source(&fenced_foreign_write)
        .expect_err("a foreign binding is not writable even behind a fence");
    let diagnostics = error.semantic().expect("semantic refusal").as_slice();
    assert!(
        diagnostics.iter().all(|diagnostic| {
            diagnostic.code() == CompilerDiagnosticCode::InvalidMutation
                && diagnostic.cause()
                    == Some(CompilerDiagnosticCause::WriteOutsideOwningDecisionArm)
        }),
        "every refusal names a write outside its owning arm: {diagnostics:?}"
    );
    assert_eq!(diagnostics.len(), 2, "the fence and the set are each named");
}
